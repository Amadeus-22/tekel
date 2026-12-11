#!/usr/bin/env bash
# Draws the picture each Telegram alert carries: the Tekel Wire masthead, the
# logo and the incident kind. One PNG per kind in internal/adapter/notify/cards,
# embedded in the binary. Run after adding a kind or changing the look
# (needs ImageMagick 6 and the DejaVu fonts); TestEveryKindHasACard fails
# until a new kind has its card.
set -euo pipefail
cd "$(dirname "$0")/.."
out=internal/adapter/notify/cards
mkdir -p "$out"
bold=/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf
regular=/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf
serif=/usr/share/fonts/truetype/dejavu/DejaVuSerif-Bold.ttf
red='#e5484d'   # data was lost or wrong
amber='#F0B90B' # data was late, repeated or quiet

# kind|title|colour
while IFS='|' read -r kind title colour; do
  convert -size 1280x640 xc:'#0b0c10' \
    \( docs/assets/logo.png -resize 150x150 \) -geometry +80+60 -composite \
    -font "$serif" -fill white -pointsize 76 -annotate +260+150 'TEKEL WIRE' \
    -font "$regular" -fill '#9aa0aa' -pointsize 28 -annotate +264+200 'Market data quality, as it happens' \
    -fill '#2a2d36' -draw 'rectangle 80,250 1200,253' \
    -fill "${!colour}" -draw 'rectangle 80,300 92,520' \
    -font "$regular" -fill "${!colour}" -pointsize 30 -annotate +124+340 'INCIDENT REPORT' \
    -font "$bold" -fill white -pointsize 84 -annotate +120+450 "$title" \
    -font "$regular" -fill '#9aa0aa' -pointsize 26 -annotate +124+510 "check: $kind" \
    -fill '#2a2d36' -draw 'rectangle 80,570 1200,572' \
    -font "$regular" -fill '#7aa2ff' -pointsize 24 -annotate +80+612 'github.com/Amadeus-22/tekel' \
    -colors 64 -strip "PNG8:$out/$kind.png"
done <<'EOF'
sequence_gap|SILENT GAP|red
duplicate|DUPLICATE TRADE|amber
out_of_order|OUT OF ORDER|amber
delayed|LATE DATA|amber
clock_skew|CLOCK SKEW|amber
price_spike|PRICE SPIKE|red
stale_stream|STREAM WENT QUIET|amber
disconnect|DISCONNECTED|red
price_deviation|PRICE DRIFT|red
EOF
ls -l "$out"
