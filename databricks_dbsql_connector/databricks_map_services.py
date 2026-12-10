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
import json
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
    QgsRasterLayer, QgsSettingsTree, QgsVectorLayer,
)

from .databricks_auth import (
    AUTH_OAUTH_U2M, _clean_host, ensure_oauth_sign_in, get_bearer_token, normalise_auth_method,
)
from .databricks_map_explain import connection_config, default_connection_name, saved_connection_names

_GROUP = "DatabricksConnector/MapServices"
_LOG = "Databricks Connector"
REFRESH_INTERVAL_MS = 5 * 60 * 1000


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


def _rest(url, token, data=None, timeout=30):
    """GET (or form POST) a fixed https URL with a bearer token; returns parsed JSON."""
    if not url.startswith("https://"):
        raise ValueError("Only https URLs are allowed")
    body = urllib.parse.urlencode(data).encode() if data else None
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if body:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    req = urllib.request.Request(url, data=body, headers=headers, method="POST" if body else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # nosec B310 - https only (checked above)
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


def add_map_service(conn_name, app_name, app_url, connection, token=None):
    """Store the token, create the WMS/WFS connections (GUI thread). Returns the authcfg ID.
    Without a token it signs in first (the dialog fetches it on a worker thread instead)."""
    check_service_name(conn_name)
    config = connection_config(connection)
    if not config.get("hostname"):
        raise ValueError(f"Saved connection '{connection}' was not found")
    token = token or app_token(config, app_name)
    if not token:
        raise OAuthRequired("Sign in to Databricks first (Connect to Databricks SQL > Sign in).")
    if not ensure_master_password():
        raise RuntimeError("QGIS needs its master password to store the sign-in")
    previous = registered_services().get(conn_name, {}).get("authcfg") or None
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

def _get_xml(url, token):
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    if not url.startswith("https://"):
        raise ValueError("Only https URLs are allowed")
    with urllib.request.urlopen(req, timeout=60) as resp:  # nosec B310 - https only (checked above)
        return ET.fromstring(resp.read())  # nosec B314 - capabilities from the user's own Databricks app


def service_layers(app_url, token):
    """[(kind, name, title)] from the app's WMS and WFS capabilities."""
    layers = []
    wms = _get_xml(app_url + "/wms?SERVICE=WMS&REQUEST=GetCapabilities", token)
    for layer in wms.iter():
        if layer.tag.endswith("Layer"):
            name = next((c.text for c in layer if c.tag.endswith("Name")), None)
            title = next((c.text for c in layer if c.tag.endswith("Title")), None)
            if name:
                layers.append(("WMS", name, title or name))
    wfs = _get_xml(app_url + "/wfs?SERVICE=WFS&VERSION=2.0.0&REQUEST=GetCapabilities", token)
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
    failed = pyqtSignal(str)

    def __init__(self, fn, *args):
        super().__init__()
        self._fn, self._args = fn, args

    def run(self):
        try:
            self.done.emit(self._fn(*self._args))
        except Exception as exc:  # shown in the dialog
            self.failed.emit(str(exc))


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
        self.status = QLabel("Pick a connection and an app, then Connect.")
        self.status.setWordWrap(True)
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

    def _run(self, fn, on_done, *args):
        worker = _Worker(fn, *args)
        worker.done.connect(on_done)
        worker.failed.connect(lambda msg: self._failed(msg))
        self._threads.append(worker)
        worker.start()

    def _failed(self, msg):
        self.status.setText(f"⚠️ {msg}")
        self.connect_btn.setEnabled(True)

    def load_apps(self, *_):
        conn = self.conn_combo.currentText()
        if not conn:
            return
        self.status.setText("Loading Databricks apps...")
        self.app_combo.clear()
        self._run(list_apps, self._apps_loaded, connection_config(conn))

    def _apps_loaded(self, apps):
        self.app_combo.clear()
        for name, url, desc, state in apps:
            label = name + ("" if state == "ACTIVE" else f" ({state.lower() or 'stopped'})")
            self.app_combo.addItem(label, (name, url))
            if desc:
                self.app_combo.setItemData(self.app_combo.count() - 1, desc, Qt.ItemDataRole.ToolTipRole)
        self.status.setText(f"{len(apps)} apps. Pick your map service (WMS/WFS) app, then Connect.")

    def _app_changed(self, *_):
        data = self.app_combo.currentData()
        if data and not self.name_edit.text().strip():
            self.name_edit.setText(f"Databricks {data[0]}")

    def connect_service(self):
        data = self.app_combo.currentData()
        conn = self.conn_combo.currentText()
        name = self.name_edit.text().strip() or (f"Databricks {data[0]}" if data else "")
        if not data or not conn or not name:
            self.status.setText("Pick a connection and an app first.")
            return
        if not ensure_master_password():
            self.status.setText("QGIS needs its master password to store the sign-in.")
            return
        app_name, app_url = data
        try:
            check_service_name(name)
        except ValueError as exc:
            self.status.setText(f"⚠️ {exc}")
            return
        self.connect_btn.setEnabled(False)
        self.status.setText(f"Signing in to {app_name}...")
        # The token (and a browser sign-in, if one is needed) comes from a worker thread
        self._run(app_token, lambda token: self._signed_in(name, app_name, app_url, conn, token),
                  connection_config(conn), app_name)

    def _signed_in(self, name, app_name, app_url, conn, token):
        try:
            self._authcfg = add_map_service(name, app_name, app_url, conn, token)
        except Exception as exc:
            self._failed(f"Couldn't connect: {exc}")
            return
        self._app_url = app_url
        self.status.setText("Reading the service's layers...")
        self._run(service_layers, self._layers_loaded, app_url, token)

    def _layers_loaded(self, layers):
        self.layer_list.clear()
        for kind, name, title in layers:
            item = QListWidgetItem(f"{kind} · {title}")
            item.setData(Qt.ItemDataRole.UserRole, (kind, name, title))
            item.setFlags(item.flags() | Qt.ItemFlag.ItemIsUserCheckable)
            item.setCheckState(Qt.CheckState.Unchecked)
            self.layer_list.addItem(item)
        name = self.name_edit.text().strip()
        self.status.setText(f"✅ Connected. '{name}' is now in the Browser panel under WMS/WMTS and WFS / OGC API "
                            f"Features. Tick layers to add them now.")
        self.connect_btn.setEnabled(True)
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
        self.status.setText(msg)
        if failed:
            QMessageBox.warning(self, "Add Databricks Map Service", msg)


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
        QgsApplication.authManager().masterPasswordVerified.connect(self._on_unlock)

    def _on_unlock(self, ok):
        if ok:
            self.refresh()

    def start(self):
        if registered_services():
            QTimer.singleShot(3000, self.refresh)   # soon after QGIS starts: tokens from last session expired
        self.timer.start()

    def refresh(self):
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