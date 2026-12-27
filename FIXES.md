# Fixes

Duplicate `/api/skills` route removed. Syntax errors fixed.

Download the latest archive and replace `main.go`:

```bash
tar -xzf agent-manager-fixed2.tar.gz
cp agent-manager-go/main.go .
git add main.go
git commit -m "Fix duplicate route"
git push
```

Or just replace the file and rebuild Docker.
