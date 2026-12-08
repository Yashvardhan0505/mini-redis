# Records docs/demo.gif with VHS (https://github.com/charmbracelet/vhs).
# CI runs it (demo.yml) from the repo root after building ./mini-redis;
# the real redis-cli talks to it.
Output docs/demo.gif
Set Shell bash
Set FontSize 18
Set Width 1100
Set Height 620
Set Padding 20
Set TypingSpeed 35ms

Hide
Type "export PS1='$ '; set +m; rm -f demo.aof; ./mini-redis -aof demo.aof 2>/dev/null & sleep 1; clear" Enter
Sleep 500ms
Show

Type "redis-cli SET greeting hello EX 60" Enter
Sleep 1s
Type "redis-cli GET greeting" Enter
Sleep 1s
Type "redis-cli TTL greeting" Enter
Sleep 1s
Type "redis-cli INCR visits" Enter
Sleep 1s
Type "redis-cli RPUSH queue first second third" Enter
Sleep 1s
Type "redis-cli LPOP queue" Enter
Sleep 1s
Type "redis-cli GET queue" Enter
Sleep 2s
Type "# restart the server: the append-only file brings everything back" Enter
Sleep 500ms
Type "kill $! && wait; (./mini-redis -aof demo.aof 2>/dev/null &); sleep 1" Enter
Sleep 1500ms
Type "redis-cli LRANGE queue 0 -1" Enter
Sleep 1s
Type "redis-cli TTL greeting" Enter
Sleep 3s
