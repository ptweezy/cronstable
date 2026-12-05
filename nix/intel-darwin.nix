# Intel Mac compatibility boundary. Keep the final native nixpkgs toolchain,
# but never relax pyproject.toml's dependency/security floors to retain it.
# Remove this adapter and the nixpkgs-intel-darwin input when retiring Intel
# Nix; other platforms never evaluate these recipe backports.
{
  pkgs,
  nixpkgs,
  pyproject,
  packages,
}:
let
  # Hydra's Intel macOS build of these packages failed, so the binary cache
  # has no copy. CI then builds them on every run and reruns their upstream
  # suites, whose timing tests (sentry-sdk's profiler tests, for example)
  # sometimes fail on slow runners. Build and import-check them like a
  # backport. Remove a name once Hydra's nixpkgs-26.05-darwin job
  # python313Packages.<name>.x86_64-darwin succeeds.
  uncached = [ "sentry-sdk" ];
  current =
    name:
    if builtins.elem name uncached then
      packages.${name}.overridePythonAttrs { doCheck = false; }
    else
      packages.${name};

  backport =
    requirement:
    let
      parts = builtins.match "([A-Za-z0-9_-]+)>=([^,; ]+).*" requirement;
      name = builtins.replaceStrings [ "_" ] [ "-" ] (builtins.elemAt parts 0);
      floor = builtins.elemAt parts 1;
      recipe = nixpkgs + "/pkgs/development/python-modules/${name}";
      # Build and import-check only, like the shared overrides: no cache
      # holds a backport, and its suite would rerun on every Intel build.
      backported = (pkgs.python3Packages.callPackage recipe { }).overridePythonAttrs {
        doCheck = false;
      };
    in
    {
      inherit name;
      value =
        if pkgs.lib.versionAtLeast packages.${name}.version floor then
          current name
        else
          backported;
    };
in
packages
// builtins.listToAttrs (
  map backport (pyproject.build-system.requires ++ pyproject.project.dependencies)
)
