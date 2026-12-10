#!/usr/bin/env bash
set -euo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repository_root"

report="${1:-artifacts/non-java-client-versions.json}"
bootstrap="${CASCADE_BOOTSTRAP_SERVERS:-127.0.0.1:19092}"
temporary_root="${TMPDIR:-/tmp}"
workspace="$(mktemp -d "$temporary_root/cascade-client-matrix.XXXXXX")"
results="$workspace/results.tsv"

cleanup() {
  case "$workspace" in
    "$temporary_root"/cascade-client-matrix.*) rm -rf -- "$workspace" ;;
    *) echo "refusing to remove unexpected matrix directory: $workspace" >&2 ;;
  esac
}
trap cleanup EXIT

for command in node npm python go dotnet; do
  command -v "$command" >/dev/null || { echo "required client tool is missing: $command" >&2; exit 1; }
done

read_versions() {
  local file="$1"
  local pattern="$2"
  mapfile -t versions < <(sed -e 's/#.*$//' -e '/^[[:space:]]*$/d' "$file")
  [[ "${#versions[@]}" -ge 2 ]] || { echo "$file must contain at least two versions" >&2; exit 1; }
  local seen=" "
  for version in "${versions[@]}"; do
    [[ "$version" =~ $pattern ]] || { echo "invalid version in $file: $version" >&2; exit 1; }
    [[ "$seen" != *" $version "* ]] || { echo "duplicate version in $file: $version" >&2; exit 1; }
    seen+="$version "
    printf '%s\n' "$version"
  done
}

record_pass() {
  printf '%s\t%s\n' "$1" "$2" >> "$results"
  printf 'CLIENT_MATRIX_PASS language=%s version=%s\n' "$1" "$2"
}

mapfile -t node_versions < <(read_versions compatibility/node/versions.txt '^[0-9]+\.[0-9]+\.[0-9]+$')
for version in "${node_versions[@]}"; do
  directory="$workspace/node-$version"
  mkdir -p "$directory"
  cp compatibility/node/smoke.js "$directory/smoke.js"
  printf '{"private":true,"dependencies":{"kafkajs":"%s"}}\n' "$version" > "$directory/package.json"
  npm install --prefix "$directory" --ignore-scripts --no-audit --no-fund --package-lock=false >/dev/null
  CASCADE_BOOTSTRAP_SERVERS="$bootstrap" node "$directory/smoke.js" "matrix-node-${version//./-}"
  record_pass node "$version"
done

mapfile -t python_versions < <(read_versions compatibility/python/versions.txt '^[0-9]+\.[0-9]+\.[0-9]+$')
for version in "${python_versions[@]}"; do
  directory="$workspace/python-$version"
  python -m venv "$directory/venv"
  if [[ -x "$directory/venv/bin/python" ]]; then python_executable="$directory/venv/bin/python"; else python_executable="$directory/venv/Scripts/python.exe"; fi
  "$python_executable" -m pip install --disable-pip-version-check --no-input "confluent-kafka==$version" >/dev/null
  CASCADE_BOOTSTRAP_SERVERS="$bootstrap" "$python_executable" compatibility/python/smoke.py "matrix-python-${version//./-}"
  record_pass python "$version"
done

mapfile -t go_versions < <(read_versions compatibility/go/versions.txt '^v[0-9]+\.[0-9]+\.[0-9]+$')
for version in "${go_versions[@]}"; do
  directory="$workspace/go-$version"
  mkdir -p "$directory"
  cp compatibility/go/main.go "$directory/main.go"
  (cd "$directory" && go mod init cascade-client-matrix >/dev/null && go get "github.com/twmb/franz-go@$version" >/dev/null && go mod tidy >/dev/null)
  (cd "$directory" && CASCADE_BOOTSTRAP_SERVERS="$bootstrap" go run . "matrix-go-${version#v}")
  record_pass go "$version"
done

mapfile -t dotnet_versions < <(read_versions compatibility/dotnet/versions.txt '^[0-9]+\.[0-9]+\.[0-9]+$')
for version in "${dotnet_versions[@]}"; do
  directory="$workspace/dotnet-$version"
  mkdir -p "$directory"
  cp compatibility/dotnet/Program.cs "$directory/Program.cs"
  printf '<Project Sdk="Microsoft.NET.Sdk"><PropertyGroup><OutputType>Exe</OutputType><TargetFramework>net8.0</TargetFramework><ImplicitUsings>enable</ImplicitUsings><Nullable>enable</Nullable></PropertyGroup><ItemGroup><PackageReference Include="Confluent.Kafka" Version="%s" /></ItemGroup></Project>\n' "$version" > "$directory/Matrix.csproj"
  CASCADE_BOOTSTRAP_SERVERS="$bootstrap" dotnet run --configuration Release --project "$directory/Matrix.csproj" -- "matrix-dotnet-${version//./-}"
  record_pass dotnet "$version"
done

mkdir -p "$(dirname "$report")"
temporary_report="$report.tmp.$$"
node - "$results" "$bootstrap" > "$temporary_report" <<'NODE'
const fs = require('node:fs')
const [resultsPath, bootstrap] = process.argv.slice(2)
const clients = fs.readFileSync(resultsPath, 'utf8').trim().split('\n').filter(Boolean).map(line => {
  const [language, version] = line.split('\t')
  return { language, version }
})
process.stdout.write(JSON.stringify({ status: 'passed', bootstrap, clients }, null, 2) + '\n')
NODE
mv -- "$temporary_report" "$report"
printf 'CLIENT_MATRIX_REPORT %s\n' "$report"
