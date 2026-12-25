# Narrated video, scene 5: 10,000 webhooks with 3 workers -> PASS.
# record_narrated.ps1 scales the workers to 3 on the host before this tape, and back after.

Output docs/media/.build/narrated/n5_simulate.mp4

Set Shell bash
Set Theme "Catppuccin Mocha"
Set FontSize 22
Set Width 1920
Set Height 880
Set Padding 36
Set TypingSpeed 22ms
Set Framerate 30

Hide
Type "source docs/media/tapes/demo_env.sh && clear" Enter
Sleep 1s
Show

Type "simulate --events 10000     # 30% duplicates, concurrent bursts, rule violations" Enter
Wait+Screen@6m /(PASS|FAIL): orders/
Sleep 6s
