# 13. Databricks map services (WMS + WFS)

[← Explain this Map](12-explain-this-map.md) · [User guide](README.md)

A **Databricks map service** is a Databricks App that serves Unity Catalog data as standard **WMS** (rasters from Volumes) and **WFS** (vector features from tables) services. The app reads everything **as you**, so your Unity Catalog permissions, row filters and column masks apply. This plugin connects QGIS to one in a single step. (The app is the open-source [Databricks OGC Services](https://github.com/danny-db/databricks-ogc-services) project.)

> **No map service yet?** Someone who can create apps in your workspace sets one up once, in about 20 minutes. [Getting started with Databricks OGC Services](https://github.com/danny-db/databricks-ogc-services/blob/main/docs/getting-started.md) walks through every step, with what you should see after each one, and there's a [setup video](https://youtu.be/K_V765OfF88) (4 min).

## Add a map service
1. You need a [saved connection](02-connect.md) that uses **OAuth (browser login / SSO)**. Databricks Apps accept OAuth sign-ins only; a personal access token connection gets a message saying so.
2. **Plugins → Databricks DBSQL Connector → Add Databricks Map Service...**
3. Pick the **Connection**, then the **Map service app** (your workspace's apps are listed; running ones first).
4. Optionally change **Connection name in QGIS** (default *Databricks <app name>*). Click **Connect**. The first time, QGIS asks for its **master password**: the sign-in is kept encrypted in the QGIS authentication database.
5. Tick the layers you want (**WMS ·** rasters, **WFS ·** feature layers) and click **Add to Map**.

## What it sets up
- Standard QGIS **WMS/WMTS** and **WFS / OGC API - Features** connections with that name, so you can add more layers later from the **Browser** panel or the Data Source Manager.
- An authentication configuration holding your Databricks sign-in, renewed automatically while QGIS is open (every 5 minutes it checks, and renews ahead of expiry).
- Saved projects store only a reference to that configuration, **never the token**, so projects stay safe to share. A colleague opening the project uses their own sign-in after adding the map service themselves.

## Good to know
- Feature layers request only what's in view, so large tables stay responsive; each request is capped at the layer's *max features* (set by the app's admin).
- The layers you see are the curated list the app's admin publishes, filtered by what you can read.
- To connect other tools (ArcGIS Pro, GDAL, Python) or QGIS without this plugin, see the app's [connection guides](https://github.com/danny-db/databricks-ogc-services/tree/main/docs).

## If Connect shows an error
| The message says | Why | What to do |
|---|---|---|
| *This app isn't a Databricks map service* | The app you picked is another kind of Databricks App (a dashboard or web map, for example). The list shows every app in the workspace, and only Databricks OGC Services apps serve WMS and WFS | Pick the map service app. No map service yet? Someone who can create apps sets one up once: [Getting started with Databricks OGC Services](https://github.com/danny-db/databricks-ogc-services/blob/main/docs/getting-started.md) |
| *Databricks Apps need an OAuth sign-in* | The connection uses a personal access token; Databricks Apps accept OAuth sign-ins only | In **Connect to Databricks SQL**, set **Auth Method** to **OAuth (browser login / SSO)**, click **Sign in**, then **Connect** again |
| *The app didn't accept your Databricks sign-in* or *The app sent the request to the Databricks sign-in page* | The app turned your saved sign-in down, for example because it was revoked | The plugin clears that sign-in. Click **Connect** again: the browser opens for a fresh sign-in. If it keeps happening, ask the app's owner whether your account may use the app |
| *You don't have access to this app* | You don't have **Can use** on the app | Ask the app's owner: **Compute → Apps → the app → Permissions → Can use** |
| *The app isn't running, or is still starting* | The app is stopped, or still installing after a start (two to three minutes) | Start it in **Compute → Apps** and wait until it shows **Running**, then **Connect** again |
| *The map service reported a problem: …* | The map service answered with an error of its own, for example its SQL warehouse is stopped | Follow the message, or pass it to the app's admin |
| *The map service answered WMS, but its /wfs address …* | Raster layers (WMS) work, but the feature layers (WFS) don't | Ask the app's admin to check the app's feature layers |
| *A map service named … already exists for another app* | That connection name is in use for a different app, for example the same app in another workspace | Pick another **Connection name in QGIS** |
| *Databricks map services need QGIS 3.30 or newer* | Map services use QGIS's connection settings from version 3.30 | Upgrade QGIS |

When Connect fails, the plugin stores no map service: no WMS/WFS connections and no saved map-service sign-in. (Your sign-in to the Databricks workspace itself, from a browser sign-in during Connect, is kept for next time.)

Version 1.9.0 could leave WMS and WFS connections behind in the **Browser** panel after a failed Connect. Right-click them there to remove them, or **Connect** to the right app under the same name to replace them.
