export SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
echo "Now we are at $SCRIPT_DIR"
cd $SCRIPT_DIR
./target/release/ssh-proxy -c config.toml
