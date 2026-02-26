import os
import requests
import base64
from dotenv import load_dotenv

load_dotenv()
SARVAM_API_KEY = os.getenv("SARVAM_API_KEY")

def synthesize_text(text="Hello, how can I help you?"):
    url = "https://api.sarvam.ai/text-to-speech"
    headers = {"api-subscription-key": SARVAM_API_KEY, "Content-Type": "application/json"}
    payload = {
        "inputs": [text],
        "target_language_code": "hi-IN",
        "speaker": "meera",
        "pitch": 0,
        "pace": 1.0,
        "loudness": 1.5,
        "speech_sample_rate": 8000,
        "enable_preprocessing": True,
        "model": "bulbul:v3"
    }

    response = requests.post(url, json=payload, headers=headers)
    if response.status_code == 200:
        audio_b64 = response.json().get("audios", [])[0]
        # Twilio needs raw u-law bytes if we decode it, or base64
        # We need to map `audios` from Sarvam.
        # Sarvam usually returns wav format by default (base64 encoded). Let's save it.
        with open("test_output.wav", "wb") as f:
            f.write(base64.b64decode(audio_b64))
        print("Success!")
    else:
        print("Failed TTS", response.text)

synthesize_text()
