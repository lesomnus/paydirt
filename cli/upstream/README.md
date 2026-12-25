The CLI bundles Payday's nine default entities from `schema/payday/`, the optional entities from `schema/past/`, `schema/notify/`, `schema/entitle/` and `schema/search/`, and their framework options and wire types from `proto/`. The files are copied from the same Apache-2.0-licensed revision. [Upstream Payday source](https://github.com/lesomnus/payday/tree/714a1431fa880b0eb5deaf9395aa050cdd7f89ac)

During generation the CLI rewrites the entity package and local imports for the consuming application. The app's Payday options select the optional entities and their domain numbers.
