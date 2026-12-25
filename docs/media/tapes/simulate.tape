# 3/4  2,000 webhooks, ~30% duplicates, concurrent bursts, rule violations -> PASS.

Output docs/media/.build/3_simulate.mp4

Set Shell bash
Set Theme "Catppuccin Mocha"
Set FontSize 14
Set Width 1280
Set Height 720
Set Padding 24
Set TypingSpeed 25ms
Set Framerate 24

Hide
Type "source docs/media/tapes/demo_env.sh && clear" Enter
Sleep 1s
Show

Type "# 2,000 webhooks: 30% duplicates (some in flight together), 25 rule violations" Enter
Sleep 600ms
Type "simulate --events 2000" Enter
Wait+Screen@4m /(PASS|FAIL): orders/
Sleep 15s
