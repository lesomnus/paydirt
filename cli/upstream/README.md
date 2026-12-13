The CLI bundles Payday's eight default entities from `schema/payday/`, the optional entities from `schema/past/`, `schema/notify/`, `schema/entitle/` and `schema/search/`, and their framework options and wire types from `proto/`. The files are copied from the same Apache-2.0-licensed revision. [Upstream Payday source](https://github.com/lesomnus/payday/tree/7eeb8aaf478f32f7f6886a00596e90e48dd586da)

During generation the CLI rewrites the entity package and local imports for the consuming application. The app's Payday options select the optional entities and their domain numbers.
