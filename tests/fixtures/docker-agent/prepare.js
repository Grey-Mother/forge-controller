const { readFileSync, writeFileSync } = require('fs');

writeFileSync('/workspace/from-prepare', 'workspace');
writeFileSync('/meta/from-prepare', 'meta');
writeFileSync('/secrets/github/token', readFileSync('/secrets/github-app/app-id', 'utf8'));
