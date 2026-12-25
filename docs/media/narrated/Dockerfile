# Narration/assembly image: the recording image (ffmpeg with libass, fonts, uv) plus piper,
# an offline neural text-to-speech engine, and one English voice. Nothing is sent anywhere
# at synthesis time.
#   docker build -t pe-narrate:dev docs/media/narrated   (after pe-vhs:dev exists)
FROM pe-vhs:dev

RUN uv venv --python 3.12 /opt/tts \
 && uv pip install --python /opt/tts/bin/python "piper-tts==1.3.0"

ARG VOICE=en_US-lessac-medium
ARG VOICE_URL=https://huggingface.co/rhasspy/piper-voices/resolve/main/en/en_US/lessac/medium
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/voices \
 && curl -fsSL -o /opt/voices/${VOICE}.onnx      ${VOICE_URL}/${VOICE}.onnx \
 && curl -fsSL -o /opt/voices/${VOICE}.onnx.json ${VOICE_URL}/${VOICE}.onnx.json
ENV PIPER_VOICE=/opt/voices/${VOICE}.onnx
