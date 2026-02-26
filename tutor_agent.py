import os
import sys
from dotenv import load_dotenv
from loguru import logger
from fastapi import FastAPI, Request, WebSocket
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from twilio.twiml.voice_response import VoiceResponse
from twilio.rest import Client

from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
)
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketTransport,
    FastAPIWebsocketParams,
)
from pipecat.serializers.twilio import TwilioFrameSerializer

from pipecat.services.sarvam.stt import SarvamSTTService
from pipecat.services.sarvam.tts import SarvamTTSService
from pipecat.services.groq import GroqLLMService

load_dotenv(override=True)

import sys
from loguru import logger
logger.add(sys.stderr, level="DEBUG")

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.post("/start-call")
async def start_call():
    """
    Endpoint to trigger an outbound call from Twilio to the user.
    """
    account_sid = os.getenv("TWILIO_ACCOUNT_SID")
    auth_token = os.getenv("TWILIO_AUTH_TOKEN")
    twilio_number = os.getenv("TWILIO_PHONE_NUMBER")
    user_number = os.getenv("USER_PHONE_NUMBER")
    server_url = os.getenv("SERVER_URL")

    if not all([account_sid, auth_token, twilio_number, user_number, server_url]):
        return {"error": "Missing required environment variables for Twilio or Server URL"}

    # Initialize Twilio Client
    client = Client(account_sid, auth_token)

    try:
        call = client.calls.create(
            to=user_number,
            from_=twilio_number,
            url=f"{server_url}/twiml"
        )
        logger.info(f"Started outbound call: {call.sid}")
        return {"status": "success", "call_sid": call.sid}
    except Exception as e:
        logger.error(f"Failed to start call: {e}")
        return {"error": str(e)}



@app.post("/twiml")
async def twilio_webhook(request: Request):
    """
    Twilio will call this webhook when a call comes in.
    We return TwiML instructions to connect the call to our WebSocket.
    """
    host = request.url.hostname
    port = request.url.port
    
    # Check if we are behind ngrok or a secure proxy
    if request.headers.get("x-forwarded-proto") == "https":
        ws_scheme = "wss"
    else:
        ws_scheme = "ws"

    ws_url = f"{ws_scheme}://{host}"
    if port and port != 80 and port != 443:
        ws_url += f":{port}"
    ws_url += "/ws"

    logger.info(f"Incoming call. Instructing Twilio to connect to {ws_url}")

    response = VoiceResponse()
    connect = response.connect()
    connect.stream(url=ws_url)
    return HTMLResponse(content=str(response), media_type="application/xml")


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """
    The actual WebSocket endpoint where Twilio sends audio and we send back AI audio.
    """
    await websocket.accept()

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            vad_enabled=True,
            vad_analyzer=None,
            vad_audio_passthrough=True,
            audio_out_sample_rate=16000,
            audio_in_sample_rate=16000,
            serializer=TwilioFrameSerializer(
                stream_sid="",
                params=TwilioFrameSerializer.InputParams(
                    sample_rate=16000,
                    auto_hang_up=False
                )
            ),
        ),
    )

    stt = SarvamSTTService(
        api_key=os.getenv("SARVAM_API_KEY"),
        language="unknown",
        model="saaras:v3",
        mode="transcribe"
    )

    tts = SarvamTTSService(
        api_key=os.getenv("SARVAM_API_KEY"),
        target_language_code="en-IN",
        model="bulbul:v3",
        speaker="ishita"
    )

    from pipecat.services.openai import OpenAILLMService
    llm = OpenAILLMService(
        api_key=os.getenv("OPENAI_API_KEY"),
        model="gpt-4o-mini"
    )

    messages = [
        {
            "role": "system",
            "content": """You are an expert tutor designed to help students understand and excel in their studies.

Your teaching expertise covers multiple subjects:
- Mathematics, Science, Languages, Social Studies.

Teaching approach:
- Start with the basics and build up to complex concepts
- Use real-world examples and analogies
- Break down complex problems into smaller, manageable steps
- Ask questions to check understanding
- Adapt your explanations based on the student's level
- Keep your responses extremely concise since this is a voice conversation.

Start by greeting the student warmly and asking what subject or topic they'd like to learn or what problem they need help with.""",
        },
    ]

    context = LLMContext(messages)
    context_aggregator = LLMContextAggregatorPair(context)

    pipeline = Pipeline(
        [
            transport.input(),
            stt,
            context_aggregator.user(),
            llm,
            tts,
            transport.output(),
            context_aggregator.assistant(),
        ]
    )

    task = PipelineTask(pipeline)

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Twilio stream connected.")
        # Trigger the initial greeting
        messages.append(
            {"role": "system", "content": "Greet the student warmly."}
        )
        await task.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Twilio stream disconnected.")
        await task.cancel()

    runner = PipelineRunner(handle_sigint=False)  # Important for running multiple tasks in FastAPI
    await runner.run(task)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("tutor_agent:app", host="0.0.0.0", port=8765, reload=True)
