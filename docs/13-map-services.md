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
