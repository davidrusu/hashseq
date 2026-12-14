# Vendored contracts

Contracts hashweb_module consumes, copied byte for byte. `tools/generate.sh` renders the
delivery client from them and checks the schema root against the frozen one, so an edit
here fails generation instead of silently changing what the hub routes to.

| File | From | Schema root |
|---|---|---|
| `delivery_module.cddl` | `dlipicar/logos-delivery` `logos-core-module` @ `3a9c90ab`, `logos_module/contracts/v1.cddl` (frozen v1, `c8184bf65`) | `6d61598a06751a798889b886a81f63381720e5ee57a2b9a9a997212e3b49b89e` |
| `lcn_metrics_source.cddl` | `logos-co/logos-sdk-common` @ `e701e580`, `logos_sdk_common/contracts/` (the interface delivery v1 `_implements`) | `3ada1c27f23d15cce47a06364185cf528b5131f94025a5ba4e66434b4b381cd3` |
