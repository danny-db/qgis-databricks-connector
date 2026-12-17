# Changelog

What changed in each release of the QGIS Databricks DBSQL Connector, newest first. For how to use each feature, see the [user guide](docs/README.md).

## v1.9.1

Thanks to [@tiems90](https://github.com/tiems90) for this release ([#21](https://github.com/danny-db/qgis-databricks-connector/pull/21)).

- **QGIS stays responsive with a map service added**: after you added a Databricks map service, QGIS could become slow or seem to freeze: the app list took long to load, ticking layers lagged, panning stuttered. The automatic sign-in renewal kept restarting itself; it now renews once when you unlock QGIS and then on its regular schedule
- **Clear Connect errors**: when the app you pick isn't a working map service, **Add Databricks Map Service** now says why and what to do (*This app isn't a Databricks map service*, sign in again, ask for **Can use**, start the app, or the map service's own error message), with a link to [the guide](docs/13-map-services.md#if-connect-shows-an-error), instead of an error such as *mismatched tag: line 11, column 6*
- **Nothing left behind**: **Connect** checks the app first and only then stores the map service (its WMS/WFS connections and the sign-in they use), so picking the wrong app stores no map service and doesn't ask for the QGIS master password
- **A rejected sign-in is cleared**: when the app turns your sign-in down, the plugin clears it, so the next **Connect** opens the browser for a fresh sign-in instead of failing the same way
- **Connection name follows the app**: **Connection name in QGIS** now updates when you pick a different app (*Databricks <app name>*). A name you typed yourself is kept, and a name already used for another app (for example the same app in another workspace) gets the connection's name added instead of taking over that map service
- **Safer map-service sign-in**: when **Add Databricks Map Service** follows a redirect, it passes your sign-in on only within the same address (scheme, host and port), and it refuses redirects to non-https addresses
- **Fixes**: layers of the previously connected app can no longer be added after you pick another app; closing the dialog cancels a Connect that is still running (minimising it, for example to finish the browser sign-in, doesn't); app names, layer titles and server messages are always shown as plain text; on QGIS older than 3.30, Add Databricks Map Service says it needs 3.30 instead of failing to open

## v1.9.0

### Databricks map services (WMS + WFS)
- **Add Databricks Map Service**: connect QGIS to a WMS/WFS map service running as a Databricks App in one step. Pick the app; the plugin signs in with your saved OAuth connection, creates standard QGIS WMS and WFS connections and adds the layers you tick
- **Read as you**: the app reads Unity Catalog data with your own sign-in, so your permissions, row filters and column masks apply. No proxy and no copied tokens
- **Safe projects**: the sign-in is kept encrypted in the QGIS authentication database and renewed automatically while QGIS is open; projects store only a reference to it

### Explain this Map
- **Knows your filters**: a filter applied in QGIS (*Layer → Filter…*) is now part of the map facts, so the model can say what the map shows and what was left out
- **Evidence you can check**: the model cites the layer, class, grid cell or warning behind each hotspot, cluster or gradient, for example *[L2.c6][B2]*. The plugin removes any citation that doesn't match the map, then tests each claim against the features in view and marks it **Confirmed**, **Not supported** or **Not checked**, with the numbers. Checks run inside QGIS; only counts per class are sent
- **Scale and zoom warnings**: the answer notes when a pattern may depend on the view, such as few features in view, class breaks set on the whole layer, quantile classes, or data aggregated to H3 cells or with `GROUP BY`
- **Option**: *Cite evidence and check claims* (on by default) for *Explain this map*, *Patterns and outliers* and custom prompts

### Genie and finding tables
- **Every Genie Agent in the picker**: workspaces with more than 20 Genie Agents now see all of them (the list follows every page)
- **Custom Query table tree loads as you expand it**: catalogs first, then schemas, tables and columns, each in a few seconds, instead of reading every column of every table up front (about a minute on a large workspace, and several minutes on Lakehouse Real-Time warehouses)
- **Discover Tables on Lakehouse Real-Time warehouses**: the search no longer stops after 5 minutes without results on large workspaces. It reads every table, so it can still take several minutes there; if it can't finish, it says so and points to the Custom Query table tree and the Browser panel, which are quick
- **Clearer messages**: if a search for spatial tables or the Custom Query table tree can't load, you see why, instead of *"No spatial tables found"*

### Sign-in
- **Back after a break**: if a saved OAuth sign-in has expired and can no longer be renewed (for example after a couple of weeks unused), **Sign in** now opens the browser to sign in again, instead of reporting an error

## v1.8.1

Thanks to [@tiems90](https://github.com/tiems90) for this release ([#18](https://github.com/danny-db/qgis-databricks-connector/pull/18)).

- **Room for longer questions**: the **Question** box in Genie Agent and Genie One, and the follow-up box in Explain this Map, start two lines tall and grow with your text up to eight lines, then scroll. The Genie window grows taller if a long question needs the room
- **Enter sends, Shift+Enter starts a new line**, so you can write and re-read a detailed question before you ask it
- **Longer custom prompts**: the Explain this Map **Options → Custom prompt** box grows with your text up to eight lines too (Enter still starts a new line there)

## v1.8.0

### Lakehouse Real-Time warehouses
- **Connect to Lakehouse Real-Time SQL warehouses** as well as standard ones. Every feature works on them: Discover Tables, the Browser panel, Add Selected Layers, Custom Query (including Add as Layer and **Save in project**), live layers, Update Layer Data, Genie and Explain this Map
- **One-click kernel install**: Real-Time warehouses connect through the Databricks SQL kernel. The first time you **Sign in**, **Test Connection**, **Discover Tables** or expand the connection in the **Browser panel**, the plugin offers to install it. It takes a few seconds and needs no restart
- **One sign-in**: with OAuth, Real-Time connections reuse the plugin's saved sign-in, so the browser opens only once, as on standard warehouses
- **Same results everywhere**: geometry from Real-Time warehouses appears as the same text as on standard warehouses, so results, layers and Genie behave identically

## v1.7.1

- **Installer**: installs the standard `databricks-sql-connector` package
- **Lakehouse Real-Time warehouses**: support is planned for a later release
- **Docs**: README rewritten around outcomes and use cases, and this changelog

## v1.7.0

### Explain this Map (frontier models on Databricks)
- **One click**: the **Explain this Map** toolbar button sends the current map to a frontier model on your Databricks workspace and streams back an explanation
- **No API key, no extra subscription**: it uses your existing Databricks sign-in and Foundation Model APIs
- **Your choice of model**: pick any image-capable model on your workspace (Claude, GPT, Gemini, Llama and more)
- **Prompt presets and custom prompts**: explain, report summary, patterns and outliers, title/caption/alt text, next analysis steps
- **Grounded in your map**: area, scale, layers and what each style encodes are sent with the image, so answers use your real layer and field names
- **Follow-up questions**, copy, and save as Markdown with the map image
- **Smoother sign-in**: OAuth sessions renew well ahead of expiry, so long Genie One and Explain this Map sessions run without interruption

### Official Genie icons
- The **Genie Agent** and **Genie One** toolbar buttons now use the official Genie icons

## v1.6.1

- **Easier, more secure project sharing**: every Databricks layer now links to your saved connection by name, so a project carries only the connection details. Projects from earlier versions are upgraded automatically when you open them
- **Summary tables as layers**: Custom Query **Add as Layer** now also works for queries without a geometry column

## v1.6.0

### Save Custom SQL Queries in the Project (issue #3)
- **Save in project**: In Custom Query, tick **Save in project** before **Add as Layer**. The query is stored in the `.qgz` and re-runs against Databricks every time the project is opened, like a PostGIS SQL layer
- **Only fetches what you see**: The layer queries Databricks for the visible map area, so large results stay responsive
- **Easy to share**: the project stores the SQL and the **saved connection's name**, so colleagues open it with their own sign-in. OAuth layers also open for colleagues without the same saved connection
- **Select, identify and refresh work**: Stable feature ids; *Refresh* re-reads the query
- **Fixed**: the plugin's Databricks data provider now recognises `GEOMETRY(n)` / `GEOGRAPHY(n)` columns, reads the extent, and handles Multi* geometry types correctly

## v1.5.1

- **Security hardening**: stronger SQL handling (names of any kind quoted safely, map extents sent as query parameters), HTTPS for every Databricks API call, and clearer diagnostics in the QGIS log. Passes the QGIS plugin site security checks
- **Qt6 ready**: modern, fully scoped Qt/QGIS code throughout, so the same plugin runs natively on QGIS 3 (Qt5) and QGIS 4 (Qt6)

## v1.5.0

### Genie One (Ask Across Your Whole Workspace)
- **New Genie One dialog**: `Plugins → Databricks DBSQL Connector → Databricks Genie One` (or the chat-bubble toolbar icon). Ask in plain English and Genie One finds the right data across the workspace, with no Genie Agent to pick
- **Live progress**: Genie One's steps (searching tables, running SQL) show while it works; **Cancel** stops the request
- **Every query, on the map**: Genie One may run several queries per answer. Pick one from the **Result** dropdown, then **Add as Layer** for spatial results
- **Open in Databricks**: Jump to the same conversation in Genie One in your browser
- **Works with both auth methods**: Personal Access Token or OAuth sign-in; uses the Genie One MCP server on Unity Gateway (`/ai-gateway/mcp-services/system.ai.genie_one_mcp`)

### Charts in the Chat (Genie Agent + Genie One)
- **Genie's own visualisations, inline**: When Genie draws a chart, it now appears in the chat just like the Databricks UI
- **Genie Agent**: shows the exact chart image Genie renders
- **Genie One**: draws Genie One's chart definition (bar, line, area, scatter, pie; dual axes, stacking, number formats) right where the answer places it
- **Auto chart**: If Genie returns chart-shaped data without a chart, the plugin draws a simple one (labelled as such)
- **Save Chart...**: Save the latest chart as a PNG

### Genie Chat is now Genie Agent
- The Genie Chat dialog is renamed **Databricks Genie Agent** to match Databricks naming (Genie Spaces are now Genie Agents). It works exactly as before

## v1.4.0

### OAuth Authentication (Browser Login / SSO)
- **Auth Method selector**: Choose **Personal Access Token** or **OAuth (browser login / SSO)** per connection
- **No token required for OAuth**: Sign in through your browser (including SSO/identity provider) — the plugin caches and refreshes the session automatically, so the browser opens only once
- **Sign in button**: Prime the OAuth flow up front before discovering tables or loading layers
- **Reused everywhere**: The cached OAuth session powers Test Connection, table discovery, layer loads, live-layer refreshes, the Browser panel, and Genie
- **Secure-by-default storage**: Tokens are written to a permission-restricted file under your QGIS profile directory
- **Fully backwards compatible**: Existing Personal Access Token connections and saved layers keep working unchanged

## v1.3.1

- **Fixed**: dependency installation on QGIS 4 macOS (in-process pip with `--no-build-isolation`, so builds no longer spawn a broken subprocess or a second QGIS)
- **Fixed**: "Couldn't load SIP module" during dependency installation (QGIS paths are kept out of build subprocesses)

## v1.3.0

### Genie Chat (Natural Language Data Queries)
- **Databricks Genie Chat**: Ask questions about your data in plain English — Genie translates them to SQL and returns results
- **Genie Space browser**: Select from available Genie Spaces (auto-populated from your workspace)
- **Conversation history**: Follow-up questions are sent within the same conversation for context-aware answers
- **Thinking indicator**: Animated status with elapsed time while Genie processes your question; Cancel button to abort
- **Smart geometry hints**: Automatically instructs Genie to return geometry as a typed column, improving layer creation success
- **Results preview**: View query results in a table (up to 100 rows shown, full dataset held in memory)
- **Add as Layer**: Auto-detect geometry columns and create QGIS memory layers from Genie results
- **Mixed geometry support**: Creates separate layers per geometry type (Point, LineString, Polygon)
- **Non-WKT geometry handling**: Automatically re-queries with `ST_ASWKT()` wrapping when needed
- **Collapsible SQL panel**: Generated SQL hidden by default — click "Show SQL" to reveal, with "Copy SQL" alongside
- **Markdown rendering**: Genie responses with bold, italic, bullet lists, and code render correctly in the chat
- **Dark mode compatible**: Explicit text colours ensure readability in both light and dark QGIS themes
- **Toolbar + menu access**: Click the Databricks icon or use `Plugins → Databricks → Databricks Genie Chat`

## v1.2.0

### Live Layers
- **Live Layer mode**: Add spatial layers that automatically refresh as you pan and zoom the map
- **Viewport-aware queries**: Only fetches features within the current map extent via `ST_INTERSECTS`, enabling work with very large datasets
- **Mixed geometry support**: Automatically detects geometry types (`SELECT DISTINCT ST_GEOMETRYTYPE`) and creates separate live layers per type (Point, LineString, Polygon) — same behaviour as standard layer loading
- **Auto-centre on first load**: Map centres on the data automatically so the first refresh always returns results
- **Smart debounce**: Rapid panning consolidates into a single query (500ms debounce timer)
- **Extent similarity check**: Small pans (<5% change) are ignored to avoid unnecessary queries
- **Toggle live mode**: Enable/disable all live layers via Plugins menu or toolbar
- **Multi-layer support**: Run multiple live layers simultaneously from different tables

### QGIS 4 / Qt6 Compatibility
Thanks to [@tiems90](https://github.com/tiems90) ([#5](https://github.com/danny-db/qgis-databricks-connector/pull/5)).

- **QGIS 4.0 support**: Full Qt6/PyQt6 compatibility while maintaining QGIS 3.16+ support
- **Qt6 compat shims**: Portable `_qt6_compat.py` module handles API differences automatically
- **Fixed**: Plugin load failures caused by removed Qt5 unscoped enums
- **Fixed**: Dependency installation on QGIS 4 macOS (switched to in-process pip)
- **Fixed**: Replaced deprecated `exec_()` with `exec()`
- **Fixed**: Hardcoded `PyQt5` import replaced with portable `qgis.PyQt` abstraction

## v1.1.1

- **Safer catalog lookups**: `information_schema` queries use parameters, and escaped SQL identifiers are documented

## v1.1.0

- **Update Layer Data from Databricks**: refresh one or several selected layers with fresh data
- **Fixed**: column names with spaces, Polygon/MultiPolygon layers from the Browser panel, and DateTime fields
- **Improved**: the dialog and the Browser panel behave the same way

## v1.0.0

- Direct connection to Databricks SQL warehouses
- Browser panel integration for browsing Unity Catalog
- Custom SQL query dialog with a database structure browser
- GEOGRAPHY and GEOMETRY data types, with mixed geometry tables split into separate layers
- Configurable layer prefix and feature limits; saved connections
