"""
Traceable explanations for Explain this Map.

The plugin labels its map facts with IDs the model must cite ([L1] layers,
[L1.c3] style classes, [W1] warnings, [E] extent, [S] scale) and draws a 3 x 3
reference grid (A1 to C3) on the image. After the answer arrives, every
citation is checked against those IDs, and each claim the model lists under
"Evidence" is tested against the features actually in view, for example
"83% of class 6 hexagons sit in A2, B1, B2: 3.9x denser than elsewhere".

It also adds warnings when a pattern may depend on scale, zoom or how the data
was aggregated. All checks run inside QGIS on the user's own layers: no rows
or attribute values are sent to the model, only counts per class.

Flow: EvidencePlan(canvas) on the main thread (reads layers and styles) ->
plan.snapshot() in the worker thread (reads features in view) ->
plan.facts_block() goes to the model -> plan.review(answer) for the user.
"""
import math
import re

from qgis.PyQt.QtGui import QColor, QFont, QPainter, QPen
from qgis.core import (
    QgsCoordinateTransform, QgsFeatureRequest, QgsGeometry, QgsMapToPixel, QgsPointXY, QgsProject,
    QgsSpatialIndex, QgsVectorLayer, QgsVectorLayerFeatureSource, QgsWkbTypes,
)

from . import databricks_ai_core as ai

GRID_COLS, GRID_ROWS = "ABC", "123"          # A1 = north-west, C3 = south-east
CELLS = [c + r for r in GRID_ROWS for c in GRID_COLS]
MAX_FEATURES = 50000        # features read per layer for the checks
FEW_FEATURES = 30           # fewer than this in view: patterns are fragile
VIEW_SLICE = 0.25           # classes built on all features but under 25% are in view
MIN_FOR_CHECK = 5           # need at least this many features to judge a claim
LIFT_CONFIRMED = 2.0        # "denser than elsewhere" ratio that counts as confirmed
_CHECKED_TYPES = {"concentration", "gradient", "cluster", "hotspot"}
_H3_RES = re.compile(r"h3_\w+\s*\([^()]*?,\s*(\d{1,2})\s*\)", re.I)


# ---------------------------------------------------------------------------
# Reference grid on the image
# ---------------------------------------------------------------------------

def draw_grid(image):
    """Draw the A1-C3 reference grid on a QImage (in place): thin lines, labels with a halo."""
    width, height = image.width(), image.height()
    painter = QPainter(image)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    painter.setPen(QPen(QColor(20, 90, 200, 150), max(1, width // 700)))
    for k in (1, 2):
        painter.drawLine(int(width * k / 3), 0, int(width * k / 3), height)
        painter.drawLine(0, int(height * k / 3), width, int(height * k / 3))
    font = QFont()
    font.setBold(True)
    font.setPixelSize(max(12, width // 45))
    painter.setFont(font)
    for cell in CELLS:
        i, j = GRID_COLS.index(cell[0]), GRID_ROWS.index(cell[1])
        x, y = int(width * i / 3) + font.pixelSize() // 3, int(height * j / 3) + font.pixelSize() + 2
        painter.setPen(QPen(QColor(255, 255, 255, 220), 3))
        for dx, dy in ((-1, 0), (1, 0), (0, -1), (0, 1)):
            painter.drawText(x + dx, y + dy, cell)
        painter.setPen(QColor(20, 90, 200))
        painter.drawText(x, y, cell)
    painter.end()
    return image


# ---------------------------------------------------------------------------
# The plan: what can be cited and checked
# ---------------------------------------------------------------------------

class EvidencePlan:
    """Citation IDs, warnings and claim checks for one Explain request."""

    def __init__(self, canvas, include_details=True, image_px=None):
        settings = canvas.mapSettings()
        if image_px:                          # the exact settings the Explain image is rendered with
            from .databricks_map_explain import render_settings
            settings = render_settings(canvas, image_px) or settings
        self.crs = settings.destinationCrs()
        # The view as drawn (rotated maps included) and how map points land on the image,
        # so grid cells are judged on the same picture the model sees
        corners = [QgsPointXY(c) for c in settings.visiblePolygon()]
        self.view = QgsGeometry.fromPolygonXY([corners + corners[:1]])   # closed, or it's a line
        self.extent = self.view.boundingBox()
        self._to_pixel = QgsMapToPixel(settings.mapToPixel())
        self._size = (settings.outputSize().width(), settings.outputSize().height())
        self.scale = canvas.scale()
        self.include_details = include_details
        self.layers = []
        for n, layer in enumerate(canvas.layers(), start=1):
            self.layers.append(self._layer_entry(f"L{n}", layer))
        self.warnings = []           # [(id, text)], filled by snapshot()
        self._snapshot_done = False

    # -- reading the project (main thread) ---------------------------------

    def _layer_entry(self, lid, layer):
        entry = {"id": lid, "name": layer.name(), "layer_id": layer.id(), "classes": [],
                 "field": None, "kind": None, "source": None, "transform": None, "to_layer": None,
                 "geom": None, "total": None, "in_view": None, "features": None,
                 "method": "", "sql": "", "scale_hidden": False}
        if layer.hasScaleBasedVisibility() and not layer.isInScaleRange(self.scale):
            entry["scale_hidden"] = True
        if not isinstance(layer, QgsVectorLayer) or not layer.isSpatial():
            return entry
        # "Point", "Line" or "Polygon" (strings work the same on QGIS 3.16 to 4.x)
        entry["geom"] = QgsWkbTypes.geometryDisplayString(QgsWkbTypes.geometryType(layer.wkbType()))
        entry["total"] = layer.featureCount()
        entry["source"] = QgsVectorLayerFeatureSource(layer)      # safe to read from a worker thread
        entry["transform"] = QgsCoordinateTransform(layer.crs(), self.crs, QgsProject.instance())
        entry["to_layer"] = QgsCoordinateTransform(self.crs, layer.crs(), QgsProject.instance())
        if layer.providerType() == "databricks":
            from .databricks_map_explain import _databricks_source
            entry["sql"] = _databricks_source(layer)
        renderer = layer.renderer()
        kind = renderer.type() if renderer is not None else ""
        if kind in ("graduatedSymbol", "categorizedSymbol") and self.include_details:
            field = renderer.classAttribute()
            entry["field"] = field if layer.fields().indexFromName(field) >= 0 else None
            if kind == "graduatedSymbol":
                entry["kind"] = "range"
                method = renderer.classificationMethod()
                entry["method"] = method.name() if method is not None else ""
                for k, rng in enumerate(renderer.ranges(), start=1):
                    entry["classes"].append({"id": f"{lid}.c{k}", "lower": rng.lowerValue(),
                                             "upper": rng.upperValue(), "label": rng.label(),
                                             "colour": rng.symbol().color().name(), "in_view": None})
            else:
                entry["kind"] = "category"
                for k, cat in enumerate(renderer.categories(), start=1):
                    entry["classes"].append({"id": f"{lid}.c{k}", "value": cat.value(),
                                             "label": cat.label() or str(cat.value()),
                                             "colour": cat.symbol().color().name(), "in_view": None})
        return entry

    # -- reading features (worker thread) ----------------------------------

    def snapshot(self, should_stop=lambda: False):
        """Read the features in view (centroid, class, and polygons for overlap checks)."""
        for entry in self.layers:
            if entry["source"] is None or should_stop():
                continue
            try:
                self._read_layer(entry)
            except Exception:  # a layer that can't be read just isn't checked
                entry["features"] = None
        self.warnings = self._make_warnings()
        self._snapshot_done = True

    def _read_layer(self, entry):
        rect = entry["to_layer"].transformBoundingBox(self.extent)
        request = QgsFeatureRequest().setFilterRect(rect).setLimit(MAX_FEATURES + 1)
        if entry["field"]:
            request.setSubsetOfAttributes([entry["field"]], entry["source"].fields())
        else:
            request.setNoAttributes()
        view = self.view
        features = []
        for feat in entry["source"].getFeatures(request):
            geom = QgsGeometry(feat.geometry())
            if geom.isEmpty():
                continue
            geom.transform(entry["transform"])
            if not geom.intersects(view):          # counted like "in view" in the map facts
                continue
            centre = geom if entry["geom"] == "Point" else geom.centroid()   # where it sits, for grid checks
            if centre.isEmpty():
                continue
            cls = self._class_of(entry, feat[entry["field"]]) if entry["field"] else None
            keep_geom = geom if entry["geom"] == "Polygon" else None
            features.append((centre.asPoint(), cls, keep_geom))
        if len(features) > MAX_FEATURES:
            entry["in_view"] = len(features)
            return                                   # too many to check: counts only
        entry["features"] = features
        entry["in_view"] = len(features)
        for k, cls in enumerate(entry["classes"]):
            cls["in_view"] = sum(1 for _, c, _ in features if c == k)

    @staticmethod
    def _class_of(entry, value):
        if value is None:
            return None
        for k, cls in enumerate(entry["classes"]):
            if entry["kind"] == "range":
                try:
                    if cls["lower"] <= float(value) <= cls["upper"]:
                        return k
                except (TypeError, ValueError):
                    return None
            elif str(cls["value"]) == str(value):
                return k
        return None

    # -- warnings ------------------------------------------------------------

    def _make_warnings(self):
        out = []

        def add(text):
            out.append((f"W{len(out) + 1}", text))
        for e in self.layers:
            name = e["name"]
            if e["scale_hidden"]:
                add(f"'{name}' [{e['id']}] is hidden at this scale (scale-dependent visibility), "
                    "so it isn't drawn on the image.")
                continue
            n, total = e["in_view"], e["total"]
            if n is not None and 0 < n < FEW_FEATURES:
                add(f"Only {n} '{name}' features [{e['id']}] are in view: a pattern this small may not "
                    "hold when you zoom out or pan.")
            if e["classes"] and n and total and total > 0 and n / total < VIEW_SLICE:
                add(f"'{name}' [{e['id']}] has {n:,} of its {total:,} features in view, but its class "
                    "breaks were set on all of them: a 'top class' here is high for the whole layer, "
                    "not necessarily for this view.")
            if "quantile" in (e["method"] or "").lower():
                add(f"'{name}' [{e['id']}] uses quantile classes (equal counts per class): colours show "
                    "rank, not size, so neighbouring classes can differ by little.")
            sql = e["sql"].lower()
            res = _H3_RES.search(e["sql"])
            if "h3_" in sql:
                add(f"'{name}' [{e['id']}] is aggregated to H3 cells"
                    + (f" (resolution {res.group(1)})" if res else "")
                    + ": hotspots depend on the cell size, and another resolution can move or merge them.")
            elif "group by" in sql:
                add(f"'{name}' [{e['id']}] is aggregated in SQL (GROUP BY): patterns depend on how the "
                    "data was grouped.")
        return out

    # -- what the model sees --------------------------------------------------

    def valid_ids(self):
        ids = {"E", "S"} | set(CELLS) | {w[0] for w in self.warnings}
        for e in self.layers:
            ids.add(e["id"])
            ids.update(c["id"] for c in e["classes"])
        return ids

    def facts_block(self):
        """Citation IDs, per-class counts in view and warnings, appended to the map facts."""
        lines = ["", "Citation IDs (cite these in [brackets]):", "- [E] the area in view; [S] the scale"]
        for e in self.layers:
            view = f", {e['in_view']:,} in view" if e["in_view"] is not None else ""
            lines.append(f"- [{e['id']}] layer '{e['name']}'{view}")
            for c in e["classes"]:
                what = (f"{c['lower']:g} to {c['upper']:g}" if e["kind"] == "range" else f"'{c['label']}'")
                count = f", {c['in_view']:,} in view" if c["in_view"] is not None else ""
                lines.append(f"  - [{c['id']}] class of '{e['field'] or 'style'}': {what}, colour {c['colour']}{count}")
        lines.append("- Grid cells [A1]..[C3] are drawn on the image: columns A-C west to east, "
                     "rows 1-3 north to south.")
        if self.warnings:
            lines.append("Warnings (patterns may depend on scale, zoom or aggregation):")
            lines += [f"- [{wid}] {text}" for wid, text in self.warnings]
        return "\n".join(lines)

    # -- checking the answer ------------------------------------------------

    def _cell_of(self, point):
        """The grid cell (A1..C3) a map point is drawn in, or None if it is off the image."""
        px = self._to_pixel.transform(QgsPointXY(point))
        width, height = self._size
        if width <= 0 or height <= 0:
            return None
        i, j = int(px.x() * 3 // width), int(px.y() * 3 // height)
        return GRID_COLS[i] + GRID_ROWS[j] if 0 <= i < 3 and 0 <= j < 3 else None

    def _layer(self, lid):
        return next((e for e in self.layers if e["id"] == lid), None)

    def check_claim(self, claim):
        """(verdict, detail): verdict is 'confirmed', 'not_supported' or 'unchecked'."""
        if "raw" in claim:
            return "unchecked", "couldn't read this evidence line"
        ctype = str(claim.get("type", "")).lower()
        classes = [c for c in claim.get("classes") or [] if isinstance(c, str)]
        cells = [c for c in claim.get("cells") or [] if c in CELLS]
        layers = [l for l in claim.get("layers") or [] if isinstance(l, str)]
        if ctype == "overlap":
            return self._check_overlap(layers, classes)
        if ctype not in _CHECKED_TYPES:
            return "unchecked", f"{ctype or 'this'} claims aren't checked automatically"
        if not cells:
            return "unchecked", "no grid cells given"
        lid = classes[0].split(".")[0] if classes else (layers[0] if layers else None)
        entry = self._layer(lid) if lid else None
        if entry is None or entry["features"] is None:
            return "unchecked", "the layer's features in view couldn't be read"
        wanted = _class_indexes(classes, lid) if classes else None
        if wanted is not None and not wanted:
            return "unchecked", "its class IDs don't match the map facts"
        feats = [f for f in entry["features"] if wanted is None or f[1] in wanted]
        if len(feats) < MIN_FOR_CHECK:
            return "unchecked", f"only {len(feats)} matching features in view"
        if len(set(cells)) == len(CELLS):
            return "unchecked", "it cites every grid cell, so there is nothing to compare it with"
        wanted_cells = set(cells)
        hit = sum(1 for pt, _, _ in feats if self._cell_of(pt) in wanted_cells)
        share, area = hit / len(feats), len(wanted_cells) / len(CELLS)
        lift = _lift(share, area)
        what = f"{', '.join(classes)} features" if classes else f"'{entry['name']}' features"
        detail = (f"{share:.0%} of {len(feats):,} {what} in view sit in {', '.join(cells)} "
                  f"({area:.0%} of the map): {_fmt_lift(lift)}")
        return ("confirmed" if lift >= LIFT_CONFIRMED else "not_supported"), detail

    def _check_overlap(self, layers, classes):
        """Do one layer's features fall in another layer's classes more than chance would give?"""
        if not classes:
            return "unchecked", "no classes given"
        poly_id = classes[0].split(".")[0]
        polys = self._layer(poly_id)
        others = [l for l in layers if l != poly_id]
        pts = self._layer(others[0]) if others else None
        if not polys or not pts or polys["features"] is None or pts["features"] is None \
                or polys["geom"] != "Polygon":
            return "unchecked", "needs a point or line layer and a polygon layer's classes"
        wanted = _class_indexes(classes, poly_id)
        shapes = [g for _, c, g in polys["features"] if c in wanted and g is not None]
        if not shapes or len(pts["features"]) < MIN_FOR_CHECK:
            return "unchecked", "too few features to judge"
        view = self.view
        area = sum(g.intersection(view).area() for g in shapes) / max(view.area(), 1e-12)
        index = QgsSpatialIndex()
        for n, g in enumerate(shapes):
            index.addFeature(n, g.boundingBox())
        hit = 0
        for pt, _, _ in pts["features"]:
            p = QgsGeometry.fromPointXY(QgsPointXY(pt))
            if any(shapes[i].contains(p) for i in index.intersects(p.boundingBox())):
                hit += 1
        share = hit / len(pts["features"])
        lift = _lift(share, area)
        detail = (f"{share:.0%} of {len(pts['features']):,} '{pts['name']}' features in view fall in "
                  f"{', '.join(classes)} ({area:.0%} of the map): {_fmt_lift(lift)}")
        return ("confirmed" if lift >= LIFT_CONFIRMED else "not_supported"), detail

    def review(self, answer, first=True):
        """The answer as shown to the user: invalid citations removed, the Evidence
        JSON replaced by a checked list, and (first answer only) the scale and zoom warnings."""
        body, claims = ai.split_evidence(answer)
        body, removed = ai.strip_invalid_citations(body, self.valid_ids())
        out = [body.rstrip()]
        if claims:
            out.append("\n\n### Evidence check")
            marks = {"confirmed": "✅ **Confirmed**", "not_supported": "⚠️ **Not supported**",
                     "unchecked": "▫️ **Not checked**"}
            for claim in claims:
                try:
                    verdict, detail = self.check_claim(claim)
                except Exception:              # one odd claim must not cost the others their checks
                    verdict, detail = "unchecked", "couldn't check this claim"
                text = claim.get("claim") or claim.get("raw") or "claim"
                out.append(f"- {marks[verdict]}: {text}. *{detail}.*")
        elif first and ai.find_citations(body):
            out.append("\n\n*The model didn't list its evidence, so its claims weren't checked.*")
        if first and self.warnings:
            out.append("\n\n### Scale and zoom")
            out += [f"- [{wid}] {text}" for wid, text in self.warnings]
        if removed:
            out.append(f"\n\n*Removed {len(removed)} citation(s) that don't match the map facts: "
                       f"{', '.join(sorted(set(removed)))}.*")
        return "\n".join(out)


def _class_indexes(classes, layer_id):
    """0-based class indexes from IDs like 'L2.c6' of one layer; malformed IDs are skipped."""
    out = set()
    for c in classes:
        m = re.fullmatch(re.escape(layer_id) + r"\.c(\d+)", str(c).strip())
        if m:
            out.add(int(m.group(1)) - 1)
    return out


def _lift(share, area):
    """How much denser the claimed area is than the rest of the map (per unit area)."""
    if area <= 0 or area >= 1:
        return 0.0
    if share >= 1:
        return math.inf
    return (share / area) / ((1 - share) / (1 - area))


def _fmt_lift(lift):
    if math.isinf(lift):
        return "all of them, none elsewhere"
    return f"{lift:.1f}x as dense as elsewhere"
