# 1/4  The same webhook 20 times at once -> processed once, 19 duplicates, 1 order.
# Also rendered as docs/media/demo.gif (top of the README). Record: docs/media/record.ps1

Output docs/media/.build/1_duplicate_burst.mp4
Output docs/media/demo.gif

Set Shell bash
Set Theme "Catppuccin Mocha"
Set FontSize 18
Set Width 1280
Set Height 440
Set Padding 24
Set TypingSpeed 25ms
Set Framerate 24

Hide
Type "source docs/media/tapes/demo_env.sh && clear" Enter
Sleep 1s
Show

Type "# A provider retry storm: the SAME payment webhook, 20 copies at once" Enter
Sleep 600ms
Type "burst --event-id evt_demo_$RUN --order-ref ord_demo_$RUN --count 20" Enter
Wait+Screen /sent 20 copies/
Sleep 2s

Type "outcomes evt_demo_$RUN        # what the worker did with the 20 deliveries" Enter
Wait+Screen /processed/
Sleep 1500ms

Type `sql "SELECT order_ref, status, total_minor FROM orders WHERE order_ref = 'ord_demo_$RUN'"` Enter
Wait+Screen /\(1 row\)/
Sleep 3s
