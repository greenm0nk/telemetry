//go:build production

package ingest

// productionBuild is true in a build with the production tag, go build -tags
// production. It refuses GODEBUG's debug output with the ops metrics export
// on, since that output can print the export's credentials. The tag marks
// production, not the plain build, so a forgotten tag ships the plain build,
// which warns on every start that it isn't a production build.
const productionBuild = true
