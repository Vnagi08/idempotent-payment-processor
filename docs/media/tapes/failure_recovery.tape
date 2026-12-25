# 2/4  Postgres goes down while a payment arrives -> retries with backoff -> exactly 1 order.

Output docs/media/.build/2_failure_recovery.mp4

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

Type "# Postgres goes down while a payment arrives" Enter
Sleep 600ms
Type "docker compose stop postgres" Enter
Wait+Screen /Stopped/
Sleep 800ms

Type "burst --event-id evt_outage_$RUN --order-ref ord_outage_$RUN --count 1   # API still says 202" Enter
Wait+Screen /sent 1 copies/
Sleep 1s

Type "postgres_back_in 10; follow_worker evt_outage_$RUN 40   # live worker log until the outcome" Enter
Wait+Screen@45s /PROCESSED/
Sleep 2s

Type `sql "SELECT order_ref, status FROM orders WHERE order_ref = 'ord_outage_$RUN'"` Enter
Wait+Screen /\(1 row\)/
Sleep 8s
