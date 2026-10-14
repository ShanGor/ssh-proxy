cd /d %~dp0
set RUST_LOG=debug
target\release\ssh-proxy.exe -c config-win.toml
