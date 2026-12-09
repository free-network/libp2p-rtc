# chutney: the Tor Project's tool for running a private Tor network (not in nixpkgs).
{
  lib,
  python3Packages,
  fetchFromGitLab,
  makeWrapper,
  tor,
  bash,
}:
python3Packages.buildPythonApplication {
  pname = "chutney";
  version = "0-unstable-2026-12-02";
  pyproject = true;

  src = fetchFromGitLab {
    domain = "gitlab.torproject.org";
    owner = "tpo/core";
    repo = "chutney";
    rev = "379b689e3b6cea2b43cb451c116c3c7b79a0e5c8";
    hash = "sha256-TEvzo7JA/2kD92HPmtQPSW6VymD9ORnavH9MiTn2pUg=";
  };

  build-system = [ python3Packages.setuptools ];
  dependencies = with python3Packages; [
    cryptography
    networkx
    paramiko
    rpyc
    typeguard
    tomli-w
  ];
  # Upstream pins exact/old versions (e.g. cryptography~=3.4); nixpkgs' current ones work.
  pythonRelaxDeps = true;

  nativeBuildInputs = [ makeWrapper ];
  postFixup = ''
    wrapProgram $out/bin/chutney \
      --set-default CHUTNEY_TOR ${lib.getExe' tor "tor"} \
      --set-default CHUTNEY_TOR_GENCERT ${lib.getExe' tor "tor-gencert"} \
      --prefix PATH : ${lib.makeBinPath [ bash ]} # runs `sh -c kill -0 <pid>` to check on tor
  '';

  meta = {
    description = "Tool for configuring and launching private Tor test networks";
    homepage = "https://gitlab.torproject.org/tpo/core/chutney";
    license = lib.licenses.bsd3;
    mainProgram = "chutney";
  };
}
