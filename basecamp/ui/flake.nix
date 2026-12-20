{
  description = "HashWeb UI - QML editor + C++ backend module over hashweb_module";

  inputs = {
    # Must be the same builder hashweb_module consumes, so the
    # logos-protocol/logos-qt-sdk chain matches across both.
    logos-module-builder.url = "github:logos-co/logos-module-builder";
    # The hub module this UI is a thin client of: the sibling flake at
    # basecamp/. TEMPORARY dev pin (absolute local path — relative `path:..`
    # doesn't resolve when this flake is itself accessed via `path:`);
    # becomes a github pin once hashseq/basecamp is published.
    # git+file, not path: (path: copies basecamp/ wholesale, rust-lib/target included).
    hashweb_module.url = "git+file:///Users/davidrusu/src/hashseq?dir=basecamp";
    # Kept in lockstep with hashweb_module's delivery pin (v0.1.3).
    logos-delivery-module.url = "github:logos-co/logos-delivery-module/v0.1.3";
  };

  outputs = inputs@{ logos-module-builder, logos-delivery-module, ... }:
    logos-module-builder.lib.mkLogosQmlModule {
      src = ./.;
      configFile = ./metadata.json;
      flakeInputs = { delivery_module = logos-delivery-module; } // inputs;
    };
}
