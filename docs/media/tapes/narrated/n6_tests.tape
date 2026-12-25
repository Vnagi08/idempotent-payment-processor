# Narrated video, scene 6: the whole suite, unit + integration (testcontainers through the
# host's Docker; host.docker.internal reaches the ports it publishes).

Output docs/media/.build/narrated/n6_tests.mp4

Set Shell bash
Set Theme "Catppuccin Mocha"
Set FontSize 28
Set Width 1920
Set Height 880
Set Padding 40
Set TypingSpeed 22ms
Set Framerate 30

Hide
Type "source docs/media/tapes/demo_env.sh && export TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal REQUIRE_DOCKER=1 && clear" Enter
Sleep 1s
Show

Type "pytest -q -p no:cacheprovider     # 205 unit + 13 integration on real containers" Enter
Wait+Screen@4m /\d+ (passed|failed)/
Sleep 5s
