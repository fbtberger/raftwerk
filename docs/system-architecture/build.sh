#!/bin/sh
#
# Copyright 2026 fbtBerger Technology
# SPDX-License-Identifier: Apache-2.0
#
# Builds system-architecture.pdf from the Markdown and the PlantUML sources.
# Needs: java + plantuml.jar (PLANTUML_JAR), graphviz, pandoc, node with playwright.
set -e
cd "$(dirname "$0")"
java -jar "${PLANTUML_JAR:-plantuml.jar}" -tsvg ./*.puml
pandoc system-architecture.md -f markdown -t html5 -s --toc --toc-depth=2 \
  --css style.css --embed-resources --metadata lang=en -o /tmp/system-architecture.html
node pdf.js /tmp/system-architecture.html system-architecture.pdf
