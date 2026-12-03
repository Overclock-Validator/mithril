{
  self,
  nixpkgs,
}: let
  systems = [
    "x86_64-linux"
    "aarch64-linux"
    "x86_64-darwin"
    "aarch64-darwin"
  ];
  forAllSystems = f: nixpkgs.lib.genAttrs systems f;
  goMod = builtins.readFile (self + "/go.mod");
  goModLines = nixpkgs.lib.splitString "\n" goMod;
  toolchainLine =
    nixpkgs.lib.findFirst (line: nixpkgs.lib.hasPrefix "toolchain go" line) null goModLines;
  goLine = nixpkgs.lib.findFirst (line: nixpkgs.lib.hasPrefix "go " line) null goModLines;
  versionLine =
    if toolchainLine != null
    then toolchainLine
    else goLine;
  versionString =
    if versionLine == null
    then null
    else if nixpkgs.lib.hasPrefix "toolchain go" versionLine
    then nixpkgs.lib.removePrefix "toolchain go" versionLine
    else nixpkgs.lib.removePrefix "go " versionLine;
  goVersion =
    if versionString == null
    then null
    else nixpkgs.lib.splitString "." versionString;
  goAttr =
    if goVersion == null || (builtins.length goVersion) < 2
    then "go"
    else if builtins.elemAt goVersion 0 == "1"
    then "go_1_${builtins.elemAt goVersion 1}"
    else "go_${builtins.elemAt goVersion 0}_${builtins.elemAt goVersion 1}";
  goFor = pkgs:
    assert versionString == "1.27.4";
    (
      if builtins.hasAttr goAttr pkgs
      then pkgs.${goAttr}
      else pkgs.go_1_26
    ).overrideAttrs (old: {
      version = versionString;
      src = pkgs.fetchurl {
        url = "https://go.dev/dl/go${versionString}.src.tar.gz";
        hash = "sha256-c8+4VxrsDAEXdofbhxY9Rqog6XeWcncokaoXZU2aYJk=";
      };
      # The pinned nixpkgs has a compatible bootstrap but an older vendor patch.
      patches = builtins.map
        (patch:
          if nixpkgs.lib.hasSuffix "go_no_vendor_checks-1.26.patch" (toString patch)
          then pkgs.fetchurl {
            url = "https://raw.githubusercontent.com/NixOS/nixpkgs/67a70befab1966b026701e8e94cf19b1543075c5/pkgs/development/compilers/go/go_no_vendor_checks-1.27.patch";
            hash = "sha256-aTpc6kAX9bAyMMAHqzldcb2EEseCpke7QlJuQ1Bk6jc=";
          }
          else patch)
        old.patches;
    });
in {
  packages = forAllSystems (
    system: let
      pkgs = import nixpkgs {inherit system;};
      go = goFor pkgs;
      buildGoModule = pkgs.buildGoModule.override {inherit go;};
      mithril = buildGoModule {
        pname = "mithril";
        version = "0.0.0";
        src = self;
        subPackages = [
          "cmd/mithril"
        ];
        vendorHash = "sha256-kFUSHH6lHOnCGFMx80eGfrsRIGrRng8u21CG0w8vn1U=";
        nativeBuildInputs = [pkgs.pkg-config];
        buildInputs = [pkgs.zstd];
        env = {
          CGO_ENABLED = "1";
        };
        # Work around missing Go field asm includes in Nix Go toolchains.
        tags = ["purego"];
        ldflags = [
          "-s"
          "-w"
        ];
      };
    in {
      inherit mithril;
      default = mithril;
    }
  );

  inherit goFor;
  inherit systems;
  inherit forAllSystems;
}
