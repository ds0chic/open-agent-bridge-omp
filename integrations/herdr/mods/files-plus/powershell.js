// PowerShell -Command parses trailing argv as source, so bind literal arguments inside it.
// Its single-quoted strings also end at curly quotes, so those are doubled too.
export const powershellArgs = (script, args) => ["-NoProfile", "-NonInteractive", "-Command",
  "$ErrorActionPreference='Stop'; $OutputEncoding=[Console]::OutputEncoding=[Text.UTF8Encoding]::new($false); & { " + script + " } " + args.map(value => "'" + String(value).replace(/['‘’‚‛]/g, "$&$&") + "'").join(" ")];
