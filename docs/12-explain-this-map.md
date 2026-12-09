# 12. Explain this Map

[← Troubleshooting](11-troubleshooting.md) · [User guide](README.md) · Next: [Map services →](13-map-services.md)

**Explain this Map** sends what's on your map to a frontier model on your Databricks workspace and streams back an explanation: the area, the patterns, hotspots and outliers, and what's worth investigating next. It uses your existing Databricks sign-in, so there's **no API key and no extra subscription**.

![Explain this Map with an explanation of a crash-hotspot map](images/06-explain-this-map.png)

## One click
1. Set up the map you want explained: layers, styling and zoom.
2. Click the **Explain this Map** toolbar button (a red map with a sparkle), or **Plugins → Databricks DBSQL Connector → Explain this Map**.
3. The explanation appears in a few seconds and fills in as it's written. The left side shows the image that was sent.

The first time, it uses your last-used saved connection and picks the best available model automatically. After that it remembers your choices.

It works on any map. Here it explains groundwater prohibition areas around Adelaide, a Unity Catalog table added with [Discover Tables](03-load-tables.md), shown in QGIS's dark theme:

![Explain this Map describing groundwater prohibition areas in metropolitan Adelaide](images/11-explain-groundwater-adelaide.png)

> You need a [saved connection](02-connect.md) first. If you don't have one, the plugin opens the connection dialog for you.

## What the model sees
Alongside a sharp image of the current view, the plugin sends **map facts**, so answers use your real names and numbers instead of guessing from colours:
- coordinate system, scale and area (longitude/latitude)
- each visible layer: name, geometry type, feature count, and how many are in view
- **what each layer's style encodes**, for example *graduated by 'crashes' in 6 classes: 20-35 (#fee5d9) … 288-4396 (#67000d)*
- any **filter applied in QGIS** (Layer → Filter…), e.g. *filtered in QGIS: "SEVERITY" = 'Fatal'*, so the model knows what was left out
- labels, selections, and the Databricks table or SQL behind each layer

With **Cite evidence and check claims** on (the default), it also sends:
- **IDs to cite**: each layer (*[L2]*), each style class (*[L2.c6] 288 to 4396, 135 in view*), the area (*[E]*) and the scale (*[S]*), plus a light **A1 to C3 grid** drawn on the image
- **Warnings** when a pattern may depend on scale, zoom or aggregation (see below)

Only **counts** are sent (features per class in view). No rows or attribute values leave QGIS.

## Evidence you can check
When the model calls something a hotspot, cluster or gradient, it cites what drove it, for example *"the top class runs through B1 to B3 [L2.c6][B2]"*. Then the plugin checks:
- **Every citation is real.** A citation that doesn't match a layer, class, warning or grid cell is removed, and the answer says so.
- **Claims are tested against your features in view, inside QGIS.** The answer ends with an **Evidence check**:
  - ✅ **Confirmed**: *56% of 135 class-6 hexagons in view sit in B1, B2, B3 (33% of the map): 2.6x as dense as elsewhere*
  - ⚠️ **Not supported**: the features don't back the claim, so treat it with care
  - ▫️ **Not checked**: claims about gaps or isolated outliers, which need a person to look
- "Overlap" claims are tested too, for example *"66% of fatal crashes in view fall in the top-class hexagons, which cover 30% of the map"*.

A check measures what's drawn and counted in the current view. It tells you whether the evidence holds up, not whether the model's reasoning is right.

### Scale and zoom warnings
The plugin adds these itself, without the model:
- only a few features in view, so a pattern may not hold when you zoom out
- class breaks set on the whole layer while only a small part of it is in view
- **quantile** classes, where colours show rank rather than size
- data **aggregated in SQL**, such as H3 cells (with the resolution) or `GROUP BY`, where hotspots depend on the cell size
- layers hidden at this scale

Citations and checks apply to **Explain this map**, **Patterns and outliers** and custom prompts. Captions and report paragraphs stay free of citations.

## Optional knobs
Everything below is optional and remembered between sessions.

| Control | What it does |
|---|---|
| **Model** | Pick any model on your workspace that can read images (Claude, GPT, Gemini, Llama and more). Only image-capable models are listed |
| **Ask for** | Prompt presets: **Explain this map** · **Summary for a report** (one polished paragraph) · **Patterns and outliers** · **Title, caption and alt text** (for layouts and accessibility) · **Next analysis steps** (QGIS or Databricks SQL) |
| **Options → Custom prompt** | Write your own instruction, e.g. *"Explain this map for a road safety committee in Victoria"*. Leave it empty to use the preset. The box grows as you type, up to eight lines |
| **Options → Include layer and style details** | Turn the map facts off to send only the image |
| **Options → Cite evidence and check claims** | On by default. Turn it off for a plain answer with no IDs, grid or checks |
| **Options → Image size** | Small (1024 px), Medium (1600 px, default) or Large (2048 px). Larger shows more detail and uses more tokens. Busy maps (for example a detailed basemap) are sent as JPEG so they always fit the model's image limit |
| **Explain** | Capture the map again (after panning, restyling or changing options) and explain it |

![Options open, with a custom prompt for a road safety committee and the model's three-bullet answer](images/09-explain-custom-prompt.png)

## After the answer
- **Ask a follow-up** about the same map, e.g. *"Which areas should we prioritise?"*, and click **Ask** (or press Enter; Shift+Enter starts a new line). The conversation continues with the same image.
- **Copy** the explanation, or **Save...** it as Markdown with the map image beside it (`.md` + `.png`, or `.jpg` for busy maps), ready for a report or wiki.
- The status line shows the model, tokens used and time taken.

## Tips
- **Style first, then explain.** A clear legend (graduated or categorised) gives the model much better material than a single colour.
- **Zoom to what matters.** The image and the facts describe the current view.
- **Add a basemap** (see [Basemaps](09-basemaps-and-styling.md)) so the model can recognise places.
- Treat the answer like a colleague's first read of the map: useful, and worth checking against your data. The **Evidence check** shows where to start.

## Where it runs
The image and map facts go to the model's serving endpoint **on your Databricks workspace**, using your saved connection's sign-in and your workspace's model access and governance (including AI Gateway settings, if your admins use them). Model availability depends on your workspace and region. If a model can't read images, or isn't available, you'll see a short message and can pick another in **Model**.
