# 4/4  The unit test suite (the integration tests run in CI against real containers).

Output docs/media/.build/4_tests.mp4

Set Shell bash
Set Theme "Catppuccin Mocha"
Set FontSize 18
Set Width 1280
Set Height 720
Set Padding 24
Set TypingSpeed 25ms
Set Framerate 24

Hide
Type "source docs/media/tapes/demo_env.sh && clear" Enter
Sleep 1s
Show

Type "# Unit tests: in-memory fakes, no Docker needed" Enter
Sleep 600ms
Type "pytest -m 'not integration' -q -p no:cacheprovider" Enter
Wait+Screen@2m /passed/
Sleep 8s
