# Narrated video, scene 3: 20 identical webhooks -> 1 processed, 19 skipped, 1 order.
# 1920x880: the build adds a 200 px caption band below (1920x1080 in total).

Output docs/media/.build/narrated/n3_burst.mp4

Set Shell bash
Set Theme "Catppuccin Mocha"
Set FontSize 30
Set Width 1920
Set Height 880
Set Padding 40
Set TypingSpeed 22ms
Set Framerate 30

Hide
Type "source docs/media/tapes/demo_env.sh && clear" Enter
Sleep 1s
Show

Type "# A retry storm: the SAME signed webhook, 20 copies at once" Enter
Sleep 800ms
Type "burst --event-id evt_vid_$RUN --order-ref ord_vid_$RUN --count 20" Enter
Wait+Screen /sent 20 copies/
Sleep 3s

Type "outcomes evt_vid_$RUN     # what the worker did with them" Enter
Wait+Screen /processed/
Sleep 3s

Type `sql "SELECT order_ref, status FROM orders WHERE order_ref = 'ord_vid_$RUN'"` Enter
Wait+Screen /\(1 row\)/
Sleep 5s
