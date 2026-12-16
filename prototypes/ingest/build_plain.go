//go:build !production

package ingest

// productionBuild is false in a build without the production tag: the plain
// build, for development and staging. Production is the tag rather than the
// default, so a release built without it, by a forgotten tag, is this
// build, and says so loudly: Run warns on every start that it isn't a
// production build, and allows GODEBUG's debug output with the ops metrics
// export on, with a warning, where a production build refuses it.
const productionBuild = false
