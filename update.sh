#!/bin/bash
set -e
cd /Users/kim_yeong/my-project/pubgm-jp-item
set -a; source .env; set +a

echo "$(date): Generating dashboard..."
python3 generate.py

git add dist/index.html
git diff --staged --quiet || (git commit -m "Update dashboard $(date +'%Y-%m-%d')" && git push)

echo "$(date): Deploying to Cloudflare..."
npx wrangler deploy
echo "$(date): Done."
