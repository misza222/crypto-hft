#!/bin/sh
# Render the design diagrams (Mermaid .mmd -> .png) offline.
# Requires: npm install -g @mermaid-js/mermaid-cli  (or a local install)
# PNGs are generated artefacts and are not committed (see .gitignore).
set -e
cd "$(dirname "$0")/../design/diagrams"
for f in *.mmd; do
  mmdc -i "$f" -o "${f%.mmd}.png" -b white -s 2
done
echo "rendered $(ls *.png | wc -l) diagrams"
