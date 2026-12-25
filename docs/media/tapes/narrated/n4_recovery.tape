# Narrated video, scene 4: Postgres down ~10 s while a payment arrives -> retries -> 1 order.

Output docs/media/.build/narrated/n4_recovery.mp4

Set Shell bash
Set Theme "Catppuccin Mocha"
Set FontSize 28
Set Width 1920
Set Height 880
Set Padding 40
Set TypingSpeed 22ms
Set Framerate 30

Hide
Type "source docs/media/tapes/demo_env.sh && clear" Enter
Sleep 1s
Show

Type "docker compose stop postgres     # the database goes down" Enter
Wait+Screen /Stopped/
Sleep 1s

Type "burst --event-id evt_vout_$RUN --order-ref ord_vout_$RUN --count 1   # API still says 202" Enter
Wait+Screen /sent 1 copies/
Sleep 1500ms

Type "postgres_back_in 10; follow_worker evt_vout_$RUN 40   # live worker log" Enter
Wait+Screen@45s /PROCESSED/
Sleep 2s

Type `sql "SELECT order_ref, status FROM orders WHERE order_ref = 'ord_vout_$RUN'"` Enter
Wait+Screen /\(1 row\)/
Sleep 5s
