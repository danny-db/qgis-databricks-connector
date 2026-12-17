"""Add a Databricks map service (WMS + WFS on Databricks Apps) to QGIS in one step.

The map service app reads Unity Catalog data as the signed-in user, so QGIS has
to send that user's Databricks OAuth token with every WMS/WFS request. Here the
plugin:

1. lists the Databricks apps the user can use (saved connection, OAuth or PAT),
2. stores the token in a QGIS *API Header* authentication config (encrypted in
   the QGIS auth database; projects only ever hold the config's ID),
3. creates standard QGIS WMS and WFS connections that use that config, and
4. renews the token in the config ahead of expiry while QGIS is open.

Layers added from the connections are ordinary QGIS WMS/WFS layers.
"""

import hashlib
import html
import json
import urllib.error
import urllib.parse
import urllib.request
from xml.etree import ElementTree as ET  # nosec B405 - only parses capabilities from the user's own Databricks app over https

from qgis.PyQt.QtCore import Qt, QThread, QTimer, pyqtSignal, QSettings
from qgis.PyQt.QtWidgets import (
    QComboBox, QDialog, QDialogButtonBox, QFormLayout, QHBoxLayout, QLabel, QLineEdit,
    QListWidget, QListWidgetItem, QMessageBox, QPushButton, QVBoxLayout,
)
from qgis.core import (
    Qgis, QgsApplication, QgsAuthMethodConfig, QgsDataSourceUri, QgsMessageLog, QgsProject,
    QgsRasterLayer, QgsVectorLayer,
)
try:
    from qgis.core import QgsSettingsTree       # QGIS 3.30+
except ImportError:                             # older QGIS: the dialog says map services need 3.30
    QgsSettingsTree = None

from .databricks_auth import (
    AUTH_OAUTH_U2M, _clean_host, ensure_oauth_sign_in, forget_saved_sign_in, get_bearer_token,
    normalise_auth_method,
)
from .databricks_map_explain import connection_config, default_connection_name, saved_connection_names

_GROUP = "DatabricksConnector/MapServices"
_LOG = "Databricks Connector"
REFRESH_INTERVAL_MS = 5 * 60 * 1000
MAP_SERVICE_HELP_URL = "https://danny-db.github.io/qgis-databricks-connector/13-map-services/#if-connect-shows-an-error"
NEEDS_QGIS_330 = "Databricks map services need QGIS 3.30 or newer."


def _log(msg, level=Qgis.MessageLevel.Info):
    QgsMessageLog.logMessage(msg, _LOG, level)


# ---------------------------------------------------------------------------
# Tokens and REST
# ---------------------------------------------------------------------------

def _https(host, path):
    host = _clean_host(host)
    if not host:
        raise ValueError("Invalid workspace host")
    return f"https://{host}{path}"


def _origin(url):
    """(scheme, host, port) of a URL, with the default port filled in."""
    p = urllib.parse.urlparse(url)
    return p.scheme, (p.hostname or "").lower(), p.port or {"https": 443, "http": 80}.get(p.scheme)


class _SameHostAuthRedirect(urllib.request.HTTPRedirectHandler):
    """Follow https redirects only; send the bearer token on only to the same scheme, host and port."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if urllib.parse.urlparse(newurl).scheme != "https":
            raise urllib.error.HTTPError(newurl, code, "Redirect to a non-https address was refused", headers, fp)
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        auth = req.unredirected_hdrs.get("Authorization")
        if new is not None and auth and _origin(new.full_url) == _origin(req.full_url):
            new.add_unredirected_header("Authorization", auth)
        return new


_OPENER = urllib.request.build_opener(_SameHostAuthRedirect)


def _open(url, token, data=None, timeout=30):
    """Open a fixed https URL with a bearer token (never sent on to another host)."""
    if not url.startswith("https://"):
        raise ValueError("Only https URLs are allowed")
    headers = {"Content-Type": "application/x-www-form-urlencoded"} if data else {}
    req = urllib.request.Request(url, data=data, headers=headers, method="POST" if data else "GET")
    if token:
        req.add_unredirected_header("Authorization", f"Bearer {token}")
    return _OPENER.open(req, timeout=timeout)  # nosec B310 - https only (checked above)


def _rest(url, token, data=None, timeout=30):
    """GET (or form POST) a fixed https URL with a bearer token; returns parsed JSON."""
    body = urllib.parse.urlencode(data).encode() if data else None
    with _open(url, token, body, timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def workspace_token(config, interactive=True):
    """A token for workspace REST calls: the OAuth access token, or the PAT.
    With interactive=False (background refresh) it never opens the browser sign-in."""
    if normalise_auth_method(config.get("auth_method")) == AUTH_OAUTH_U2M:
        token = get_bearer_token(config["hostname"], None, auth_method=AUTH_OAUTH_U2M)
        return token or (ensure_oauth_sign_in(config["hostname"]) if interactive else None)
    return config.get("access_token")


def list_apps(config):
    """[(name, url, description, state)] for the Databricks apps on the workspace (running ones first)."""
    token = workspace_token(config)
    apps, page = [], None
    while True:
        url = _https(config["hostname"], "/api/2.0/apps" + (f"?page_token={urllib.parse.quote(page)}" if page else ""))
        data = _rest(url, token)
        for a in data.get("apps", []):
            if a.get("url"):
                state = (a.get("compute_status") or {}).get("state", "")
                apps.append((a["name"], a["url"].rstrip("/"), a.get("description") or "", state))
        page = data.get("next_page_token")
        if not page:
            break
    apps.sort(key=lambda a: (a[3] != "ACTIVE", a[0]))
    return apps


class OAuthRequired(Exception):
    """Databricks Apps accept OAuth tokens only (not personal access tokens)."""


def app_token(config, app_name, interactive=True):
    """A token the Databricks Apps gateway accepts: the user's OAuth token.

    Databricks Apps don't accept personal access tokens, and a user's PAT can't
    be exchanged for an app token, so map services need an OAuth connection.
    """
    if normalise_auth_method(config.get("auth_method")) != AUTH_OAUTH_U2M:
        raise OAuthRequired("Databricks Apps need an OAuth sign-in. Pick a connection that uses "
                            "'OAuth (browser login / SSO)', or switch this one to OAuth in "
                            "Connect to Databricks SQL and click Sign in.")
    return workspace_token(config, interactive)


# ---------------------------------------------------------------------------
# QGIS auth config + WMS/WFS connections
# ---------------------------------------------------------------------------

def ensure_master_password():
    """The QGIS auth database needs its master password (QGIS asks the user once)."""
    am = QgsApplication.authManager()
    return am.masterPasswordIsSet() or am.setMasterPassword(True)


def stable_authcfg_id(app_url):
    """The auth config ID for an app: derived from its URL, so a colleague who adds the
    same map service gets the same ID and a shared project's layers find their sign-in."""
    digest = int(hashlib.sha256(app_url.rstrip("/").lower().encode("utf-8")).hexdigest(), 16)
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    tail = "".join(alphabet[(digest >> (6 * i)) % 36] for i in range(5))
    return "db" + tail


def upsert_authcfg(service_name, token, authcfg_id=None, new_id=None):
    """Create or update the API Header config holding 'Authorization: Bearer <token>'.
    A new config takes new_id when it is free (see stable_authcfg_id)."""
    am = QgsApplication.authManager()
    cfg = QgsAuthMethodConfig()
    known = set(am.configIds())
    for existing in (authcfg_id, new_id):
        if existing in known and am.loadAuthenticationConfig(existing, cfg, True) and cfg.method() == "APIHeader" \
                and cfg.name().startswith("Databricks map service"):
            authcfg_id = existing
            break
    else:
        authcfg_id = None
    if authcfg_id:
        if cfg.config("Authorization") == f"Bearer {token}":
            return authcfg_id
        cfg.setConfig("Authorization", f"Bearer {token}")
        am.updateAuthenticationConfig(cfg)
        return authcfg_id
    cfg = QgsAuthMethodConfig("APIHeader")
    cfg.setName(f"Databricks map service: {service_name}")
    cfg.setConfig("Authorization", f"Bearer {token}")
    if new_id and am.configIdUnique(new_id):
        cfg.setId(new_id)
    result = am.storeAuthenticationConfig(cfg)
    ok = result[0] if isinstance(result, tuple) else result
    if not ok:
        raise RuntimeError("Could not save the sign-in to the QGIS authentication database")
    return cfg.id()


def _ows_setting(service, conn_name, key, value):
    if QgsSettingsTree is None:
        raise RuntimeError(NEEDS_QGIS_330)
    node = QgsSettingsTree.node("connections").childNode("ows").childNode("connections")
    node.childSetting(key).setVariantValue(value, [service, conn_name])


def register_connections(conn_name, app_url, authcfg_id):
    """Standard QGIS WMS and WFS connections (Browser panel / Data Source Manager)."""
    for service, path in (("wms", "/wms"), ("wfs", "/wfs")):
        _ows_setting(service, conn_name, "url", app_url + path)
        _ows_setting(service, conn_name, "authcfg", authcfg_id)
    _ows_setting("wfs", conn_name, "version", "2.0.0")


def remember_service(conn_name, app_name, app_url, connection, authcfg_id):
    s = QSettings()
    base = f"{_GROUP}/{conn_name}"
    for k, v in (("app_name", app_name), ("app_url", app_url), ("connection", connection), ("authcfg", authcfg_id)):
        s.setValue(f"{base}/{k}", v)


def registered_services():
    s = QSettings()
    s.beginGroup(_GROUP)
    names = s.childGroups()
    s.endGroup()
    return {n: {k: s.value(f"{_GROUP}/{n}/{k}", "") for k in ("app_name", "app_url", "connection", "authcfg")}
            for n in names}


def check_service_name(conn_name):
    if any(c in conn_name for c in "/\\"):
        raise ValueError("The connection name can't contain / or \\")


def _same_app(url_a, url_b):
    return (url_a or "").rstrip("/").lower() == (url_b or "").rstrip("/").lower()


def name_conflict(conn_name, app_url):
    """A message if conn_name is already a map service for another app, else None. Reusing it
    would point that service's sign-in, and the layers in projects that use it, at this app."""
    existing = registered_services().get(conn_name)
    if existing and existing.get("app_url") and not _same_app(existing["app_url"], app_url):
        return (f"A map service named '{conn_name}' already exists for another app ({existing['app_url']}). "
                f"Pick another name in Connection name in QGIS.")
    return None


def default_service_name(app_name, app_url, connection):
    """'Databricks <app>', plus the connection's name when that is taken by another app."""
    name = f"Databricks {app_name}"
    return f"{name} ({connection})" if name_conflict(name, app_url) else name


def add_map_service(conn_name, app_name, app_url, connection, token=None):
    """Store the token, create the WMS/WFS connections (GUI thread). Returns the authcfg ID.
    Without a token it signs in first (the dialog fetches it on a worker thread instead)."""
    check_service_name(conn_name)
    config = connection_config(connection)
    if not config.get("hostname"):
        raise ValueError(f"Saved connection '{connection}' was not found")
    conflict = name_conflict(conn_name, app_url)
    if conflict:
        raise ValueError(conflict)
    token = token or app_token(config, app_name)
    if not token:
        raise OAuthRequired("Sign in to Databricks first (Connect to Databricks SQL > Sign in).")
    if not ensure_master_password():
        raise RuntimeError("QGIS needs its master password to store the sign-in")
    previous = registered_services().get(conn_name, {}).get("authcfg") or None   # same app (checked above)
    authcfg_id = upsert_authcfg(conn_name, token, previous, stable_authcfg_id(app_url))
    register_connections(conn_name, app_url, authcfg_id)
    remember_service(conn_name, app_name, app_url, connection, authcfg_id)
    return authcfg_id


def fetch_tokens(services):
    """{service name: token} for services whose saved sign-in still works. Network only,
    so it runs on a worker thread; never opens the browser sign-in."""
    tokens = {}
    for conn_name, svc in services.items():
        try:
            config = connection_config(svc["connection"])
            token = config.get("hostname") and app_token(config, svc["app_name"], interactive=False)
            if token:
                tokens[conn_name] = token
            else:
                _log(f"Map service '{conn_name}': sign in again (Plugins > Databricks > Connect)",
                     Qgis.MessageLevel.Warning)
        except Exception as exc:  # keep QGIS quiet; the next request shows a clear error
            _log(f"Map service '{conn_name}': token refresh failed ({exc})", Qgis.MessageLevel.Warning)
    return tokens


def apply_tokens(tokens):
    """Write fetched tokens to the QGIS auth database (GUI thread). A config that was
    deleted is created again and the WMS/WFS connections are pointed at it."""
    if not QgsApplication.authManager().masterPasswordIsSet():
        return 0
    services = registered_services()
    for conn_name, token in tokens.items():
        svc = services.get(conn_name)
        if not svc:
            continue
        authcfg_id = upsert_authcfg(conn_name, token, svc["authcfg"] or None, stable_authcfg_id(svc["app_url"]))
        if authcfg_id != svc["authcfg"]:
            register_connections(conn_name, svc["app_url"], authcfg_id)
            remember_service(conn_name, svc["app_name"], svc["app_url"], svc["connection"], authcfg_id)
    return len(tokens)


def refresh_tokens():
    """Renew every registered service's token now, on this thread (tests and scripts)."""
    return apply_tokens(fetch_tokens(registered_services()))


# ---------------------------------------------------------------------------
# Capabilities and layers
# ---------------------------------------------------------------------------

class MapServiceError(Exception):
    """Connect failed in a way the user can act on; the message says what to do.
    sign_in_rejected: the app turned the Databricks sign-in down (the dialog then clears it)."""

    def __init__(self, message, sign_in_rejected=False):
        super().__init__(message)
        self.sign_in_rejected = sign_in_rejected


_SIGN_IN_CLEARED = ("The plugin has cleared that sign-in: click Connect again to sign in fresh in the browser. "
                    "If it keeps happening, ask the app's owner whether your account may use the app.")


def _not_a_map_service(why):
    return MapServiceError(
        f"This app isn't a Databricks map service: {why}. Pick an app that runs Databricks OGC "
        f"Services (WMS + WFS), or ask someone who can create apps to set one up. "
        f"How to: {MAP_SERVICE_HELP_URL}")


def _wfs_problem(why):
    return MapServiceError(
        f"The map service answered WMS, but its /wfs address {why}. Ask the app's admin to check its "
        f"feature (WFS) layers, then Connect again. {MAP_SERVICE_HELP_URL}")


def _http_problem(code, reason, path, kind="WMS"):
    if code == 401:
        return MapServiceError(f"The app didn't accept your Databricks sign-in (HTTP 401). {_SIGN_IN_CLEARED} "
                               f"{MAP_SERVICE_HELP_URL}", sign_in_rejected=True)
    if code == 403:
        return MapServiceError(
            "You don't have access to this app (HTTP 403). Ask its owner for Can use on the app "
            f"(Compute > Apps > the app > Permissions). {MAP_SERVICE_HELP_URL}")
    if kind == "WFS":                          # /wms just answered, so the app is a running map service
        return _wfs_problem(f"failed (HTTP {code} {reason})")
    if code == 404:
        return _not_a_map_service(f"it has no {path} address (HTTP 404)")
    if code in (502, 503, 504):
        return MapServiceError(
            f"The app isn't running, or is still starting (HTTP {code}). Start it in Compute > Apps, "
            f"wait until it shows Running, then Connect again. {MAP_SERVICE_HELP_URL}")
    return MapServiceError(f"The app answered {path} with HTTP {code} {reason}. {MAP_SERVICE_HELP_URL}")


def _exception_report(body):
    """The message of an OGC exception report (WMS ServiceExceptionReport / OWS ExceptionReport), or None."""
    try:
        root = ET.fromstring(body)  # nosec B314 - a reply from the user's own Databricks app
    except ET.ParseError:
        return None
    if not root.tag.endswith("ExceptionReport"):
        return None
    return "; ".join(el.text.strip() for el in root.iter()
                     if el.tag.endswith(("ServiceException", "ExceptionText")) and el.text and el.text.strip()) \
        or "no details given"


def _get_xml(url, token, kind):
    """The app's capabilities document for kind ("WMS" or "WFS"), or a MapServiceError
    that explains what the app returned instead (a web page, a sign-in page, an HTTP error)."""
    path = "/" + kind.lower()
    try:
        with _open(url, token, timeout=60) as resp:
            body, final_url = resp.read(), resp.geturl()
    except urllib.error.HTTPError as exc:
        code, reason = exc.code, exc.reason
        try:
            error_body = exc.read(65536) or b""
        except Exception:
            error_body = b""
        exc.close()                                   # don't keep the failed response open
        report = _exception_report(error_body) if error_body else None
        if report and code not in (401, 403):
            raise MapServiceError(f"The map service reported a problem (HTTP {code}): {report}. "
                                  f"{MAP_SERVICE_HELP_URL}") from None
        raise _http_problem(code, reason, path, kind) from None
    report = _exception_report(body)
    if report:
        raise MapServiceError(f"The map service reported a problem: {report}. {MAP_SERVICE_HELP_URL}")
    try:
        root = ET.fromstring(body)  # nosec B314 - capabilities from the user's own Databricks app
    except ET.ParseError:
        root = None
    roots = ("WMS_Capabilities", "WMT_MS_Capabilities") if kind == "WMS" else ("WFS_Capabilities",)  # WMS 1.3 / 1.1.1
    if root is not None and root.tag.endswith(roots):
        return root                    # capabilities, also when served after an (https) redirect
    if _origin(final_url) != _origin(url):
        # The Apps gateway sends requests it can't authenticate to the workspace sign-in page
        raise MapServiceError("The app sent the request to the Databricks sign-in page instead of answering: "
                              f"it didn't accept your sign-in. {_SIGN_IN_CLEARED} {MAP_SERVICE_HELP_URL}",
                              sign_in_rejected=True)
    if root is None:
        looks_like_html = body.lstrip()[:15].lower().startswith((b"<!doctype html", b"<html"))
        what = (f"returned a web page instead of a {kind} service" if looks_like_html
                else f"didn't return {kind} capabilities")
    else:
        what = f"didn't return {kind} capabilities"
    raise (_wfs_problem(what) if kind == "WFS" else _not_a_map_service(f"its {path} address {what}"))


def service_layers(app_url, token):
    """[(kind, name, title)] from the app's WMS and WFS capabilities."""
    layers = []
    wms = _get_xml(app_url + "/wms?SERVICE=WMS&REQUEST=GetCapabilities", token, "WMS")
    for layer in wms.iter():
        if layer.tag.endswith("Layer"):
            name = next((c.text for c in layer if c.tag.endswith("Name")), None)
            title = next((c.text for c in layer if c.tag.endswith("Title")), None)
            if name:
                layers.append(("WMS", name, title or name))
    wfs = _get_xml(app_url + "/wfs?SERVICE=WFS&VERSION=2.0.0&REQUEST=GetCapabilities", token, "WFS")
    for ft in wfs.iter():
        if ft.tag.endswith("FeatureType"):
            name = next((c.text for c in ft if c.tag.endswith("Name")), None)
            title = next((c.text for c in ft if c.tag.endswith("Title")), None)
            if name:
                layers.append(("WFS", name, title or name))
    return layers


def make_layer(kind, name, title, app_url, authcfg_id):
    uri = QgsDataSourceUri()
    uri.setAuthConfigId(authcfg_id)
    if kind == "WMS":
        for key, value in (("contextualWMSLegend", "0"), ("crs", "EPSG:4326"), ("dpiMode", "7"),
                           ("format", "image/png"), ("layers", name), ("styles", ""),
                           ("tilePixelRatio", "0"), ("url", f"{app_url}/wms")):
            uri.setParam(key, value)
        return QgsRasterLayer(bytes(uri.encodedUri()).decode("utf-8"), title, "wms")
    for key, value in (("pagingEnabled", "default"), ("preferCoordinatesForWfsT11", "false"),
                       ("restrictToRequestBBOX", "1"), ("srsname", "EPSG:4326"), ("typename", name),
                       ("url", f"{app_url}/wfs"), ("version", "2.0.0")):
        uri.setParam(key, value)
    return QgsVectorLayer(uri.uri(False), title, "WFS")


# ---------------------------------------------------------------------------
# Dialog
# ---------------------------------------------------------------------------

class _Worker(QThread):
    done = pyqtSignal(object)
    failed = pyqtSignal(object)        # the exception

    def __init__(self, fn, *args):
        super().__init__()
        self._fn, self._args = fn, args

    def run(self):
        try:
            self.done.emit(self._fn(*self._args))
        except Exception as exc:  # shown in the dialog
            self.failed.emit(exc)


class MapServiceDialog(QDialog):
    """Pick a saved connection and a Databricks map service app; add its layers."""

    def __init__(self, iface, parent=None):
        super().__init__(parent)
        self.iface = iface
        self.setWindowTitle("Add Databricks Map Service")
        self.resize(640, 520)
        self._threads = []
        self._authcfg = None
        self._app_url = None
        self._auto_name = ""       # the name this dialog filled in, so it can follow the picked app
        self._cancelled = False    # set when the dialog is closed while Connect runs

        form = QFormLayout()
        self.conn_combo = QComboBox()
        self.conn_combo.addItems(saved_connection_names())
        default = default_connection_name()
        if default:
            self.conn_combo.setCurrentText(default)
        form.addRow("Connection:", self.conn_combo)
        app_row = QHBoxLayout()
        self.app_combo = QComboBox()
        self.app_combo.setEditable(False)
        self.reload_btn = QPushButton("Reload")
        app_row.addWidget(self.app_combo, 1)
        app_row.addWidget(self.reload_btn)
        form.addRow("Map service app:", app_row)
        self.name_edit = QLineEdit()
        self.name_edit.setPlaceholderText("Name for the WMS/WFS connections")
        form.addRow("Connection name in QGIS:", self.name_edit)

        self.connect_btn = QPushButton("Connect")
        self.connect_btn.setDefault(True)
        self.status = QLabel()
        self.status.setWordWrap(True)
        self.status.setOpenExternalLinks(True)     # error messages link to the guide
        self._status("Pick a connection and an app, then Connect.")
        self.layer_list = QListWidget()
        buttons = QDialogButtonBox()
        self.add_btn = buttons.addButton("Add to Map", QDialogButtonBox.ButtonRole.AcceptRole)
        self.add_btn.setEnabled(False)
        buttons.addButton(QDialogButtonBox.StandardButton.Close).clicked.connect(self.close)

        layout = QVBoxLayout(self)
        layout.addLayout(form)
        layout.addWidget(self.connect_btn)
        layout.addWidget(self.status)
        layout.addWidget(QLabel("Layers:"))
        layout.addWidget(self.layer_list, 1)
        layout.addWidget(buttons)

        self.conn_combo.currentTextChanged.connect(self.load_apps)
        self.reload_btn.clicked.connect(self.load_apps)
        self.app_combo.currentIndexChanged.connect(self._app_changed)
        self.connect_btn.clicked.connect(self.connect_service)
        self.add_btn.clicked.connect(self.add_selected)
        if self.conn_combo.count():
            self.load_apps()

    def hideEvent(self, event):
        # Close only hides the dialog: drop a Connect that is still running. A spontaneous hide
        # is the window system minimising it (or its owner, on Windows) while the user signs
        # in to the browser; that Connect must carry on.
        if not event.spontaneous():
            self._cancelled = True
        super().hideEvent(event)

    def _run(self, fn, on_done, *args, on_error=None):
        worker = _Worker(fn, *args)
        worker.done.connect(on_done)
        worker.failed.connect(on_error or (lambda exc: self._failed(str(exc))))
        self._threads.append(worker)
        worker.start()

    def _status(self, text):
        """Plain text: app names, layer titles and server messages are never read as HTML."""
        self.status.setTextFormat(Qt.TextFormat.PlainText)
        self.status.setText(text)

    def _set_busy(self, busy):
        for widget in (self.conn_combo, self.app_combo, self.reload_btn, self.name_edit, self.connect_btn):
            widget.setEnabled(not busy)

    def _failed(self, msg):
        # Rich text so the help link can be clicked; the message itself is escaped
        text = html.escape(str(msg), quote=False).replace(
            MAP_SERVICE_HELP_URL, f'<a href="{MAP_SERVICE_HELP_URL}">{MAP_SERVICE_HELP_URL}</a>')
        # QGIS's warning icon, not the "⚠️" emoji: on Qt5 (QGIS 3) its variation selector
        # makes a word-wrapped label drop or garble the text
        icon = QgsApplication.iconPath("mIconWarning.svg")
        self.status.setTextFormat(Qt.TextFormat.RichText)
        self.status.setText(f'<img src="{icon}" width="16" height="16"> {text}')
        self._set_busy(False)

    def _clear_layers(self):
        """Forget the connected app: its layers must not be added against another app's address."""
        self._authcfg = self._app_url = None
        self.layer_list.clear()
        self.add_btn.setEnabled(False)

    def load_apps(self, *_):
        conn = self.conn_combo.currentText()
        if not conn:
            return
        self._status("Loading Databricks apps...")
        self.app_combo.clear()
        self._run(list_apps, lambda apps: self._apps_loaded(apps, conn), connection_config(conn),
                  on_error=lambda exc: conn == self.conn_combo.currentText() and self._failed(str(exc)))

    def _apps_loaded(self, apps, conn=None):
        if conn is not None and conn != self.conn_combo.currentText():
            return                 # a late answer for a connection that is no longer picked
        self.app_combo.clear()
        for name, url, desc, state in apps:
            label = name + ("" if state == "ACTIVE" else f" ({state.lower() or 'stopped'})")
            self.app_combo.addItem(label, (name, url))
            if desc:
                self.app_combo.setItemData(self.app_combo.count() - 1, desc, Qt.ItemDataRole.ToolTipRole)
        self._status(f"{len(apps)} apps. Pick your map service (WMS/WFS) app, then Connect.")

    def _app_changed(self, *_):
        """Name the connections after the picked app, unless the user typed a name of their own."""
        data = self.app_combo.currentData()
        if data and self._app_url and not _same_app(data[1], self._app_url):
            self._clear_layers()
        current = self.name_edit.text().strip()
        if data and (not current or current == self._auto_name):
            self._auto_name = default_service_name(data[0], data[1], self.conn_combo.currentText())
            self.name_edit.setText(self._auto_name)

    def connect_service(self):
        data = self.app_combo.currentData()
        conn = self.conn_combo.currentText()
        name = self.name_edit.text().strip() or (default_service_name(data[0], data[1], conn) if data else "")
        if not data or not conn or not name:
            self._status("Pick a connection and an app first.")
            return
        if QgsSettingsTree is None:
            self._failed(NEEDS_QGIS_330)
            return
        app_name, app_url = data
        try:
            check_service_name(name)
            conflict = name_conflict(name, app_url)
            if conflict:
                raise ValueError(conflict)
        except ValueError as exc:
            self._failed(str(exc))
            return
        self._clear_layers()
        self._cancelled = False
        self._set_busy(True)
        self._status(f"Signing in to {app_name}...")
        # The token (and a browser sign-in, if one is needed) comes from a worker thread
        self._run(app_token, lambda token: self._signed_in(name, app_name, app_url, conn, token),
                  connection_config(conn), app_name)

    def _signed_in(self, name, app_name, app_url, conn, token):
        # Check that the app is a map service before storing anything (sign-in, connections),
        # so a wrong app leaves no map service behind and doesn't ask for the master password
        if self._cancelled:
            return self._set_busy(False)
        if not token:                       # the browser sign-in was cancelled or failed
            self._failed("Sign in to Databricks first (Connect to Databricks SQL > Sign in), then Connect again.")
            return
        self._status("Reading the service's layers...")
        self._run(service_layers, lambda layers: self._checked(name, app_name, app_url, conn, token, layers),
                  app_url, token, on_error=lambda exc: self._check_failed(exc, conn))

    def _check_failed(self, exc, conn):
        if getattr(exc, "sign_in_rejected", False):
            # Sign in would keep reusing a token the app turned down: clear it so Connect signs in fresh
            try:
                forget_saved_sign_in(connection_config(conn).get("hostname"))
            except Exception as forget_exc:  # never hide the real error
                _log(f"Couldn't clear the saved sign-in: {forget_exc}", Qgis.MessageLevel.Warning)
        self._failed(str(exc))

    def _checked(self, name, app_name, app_url, conn, token, layers):
        if self._cancelled:                 # closed meanwhile: don't ask for the master password now
            return self._set_busy(False)
        try:
            self._authcfg = add_map_service(name, app_name, app_url, conn, token)
        except Exception as exc:
            self._failed(f"Couldn't connect: {exc}")
            return
        self._app_url = app_url
        self._layers_loaded(layers, name)

    def _layers_loaded(self, layers, name):
        self.layer_list.clear()
        for kind, layer_name, title in layers:
            item = QListWidgetItem(f"{kind} · {title}")
            item.setData(Qt.ItemDataRole.UserRole, (kind, layer_name, title))
            item.setFlags(item.flags() | Qt.ItemFlag.ItemIsUserCheckable)
            item.setCheckState(Qt.CheckState.Unchecked)
            self.layer_list.addItem(item)
        # name: the connection name saved at Connect (the field may have changed since)
        self._status(f"✅ Connected. '{name}' is now in the Browser panel under WMS/WMTS and WFS / OGC API "
                     f"Features. Tick layers to add them now.")
        self._set_busy(False)
        self.add_btn.setEnabled(bool(layers))

    def add_selected(self):
        added, failed = [], []
        for i in range(self.layer_list.count()):
            item = self.layer_list.item(i)
            if item.checkState() != Qt.CheckState.Checked:
                continue
            kind, name, title = item.data(Qt.ItemDataRole.UserRole)
            layer = make_layer(kind, name, title, self._app_url, self._authcfg)
            if layer.isValid():
                QgsProject.instance().addMapLayer(layer)
                added.append(title)
            else:
                failed.append(f"{title}: {layer.error().summary() or 'invalid'}")
        msg = f"Added {len(added)} layer(s)." + (f" Couldn't add: {'; '.join(failed)}" if failed else "")
        self._status(msg)                    # titles and errors come from the app: plain text only
        if failed:
            box = QMessageBox(QMessageBox.Icon.Warning, "Add Databricks Map Service", msg,
                              QMessageBox.StandardButton.Ok, self)
            box.setTextFormat(Qt.TextFormat.PlainText)
            box.exec()


class TokenRefresher:
    """Keeps every registered map service's token fresh while QGIS runs.

    Tokens are fetched on a worker thread and written to the auth database on the
    GUI thread. A refresh also runs when the QGIS auth database is unlocked, so a
    project opened after a restart doesn't load its layers with yesterday's token.
    """

    def __init__(self):
        self.timer = QTimer()
        self.timer.setInterval(REFRESH_INTERVAL_MS)
        self.timer.timeout.connect(self.refresh)
        self._worker = None
        self._unlocked = False
        QgsApplication.authManager().masterPasswordVerified.connect(self._on_unlock)

    def _on_unlock(self, ok):
        # QGIS emits masterPasswordVerified on every master password check, not only when
        # the user unlocks: apply_tokens() and each WMS/WFS request trigger one too.
        # Refreshing on every emission made each refresh start the next, forever.
        if not ok:
            self._unlocked = False
        elif not self._unlocked:
            self._unlocked = True
            self.refresh()

    def start(self):
        if registered_services():
            QTimer.singleShot(3000, self.refresh)   # soon after QGIS starts: tokens from last session expired
        self.timer.start()

    def refresh(self):
        # Follow the real lock state: QGIS emits nothing when the cached master password is cleared.
        # While locked, tokens are still renewed (that keeps the OAuth sign-in alive); apply_tokens
        # writes them once QGIS is unlocked, and the next unlock refreshes again.
        self._unlocked = QgsApplication.authManager().masterPasswordIsSet()
        services = registered_services()
        if not services or (self._worker is not None and self._worker.isRunning()):
            return
        self._worker = _Worker(fetch_tokens, services)
        self._worker.done.connect(apply_tokens)
        self._worker.start()

    def stop(self):
        self.timer.stop()
        try:
            QgsApplication.authManager().masterPasswordVerified.disconnect(self._on_unlock)
        except (TypeError, RuntimeError):
            pass                                  # already disconnected
        if self._worker is not None:
            self._worker.wait(5000)