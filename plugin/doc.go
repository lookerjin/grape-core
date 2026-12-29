// Package plugin installs and records product extension bundles.
//
// A bundle may contain skills, MCP config, hooks, rules, commands, and agent
// templates. This package validates manifests, components, conflicts, and grants
// against staged copies without executing bundles. The runtime assembles the
// component list it returns.
package plugin
