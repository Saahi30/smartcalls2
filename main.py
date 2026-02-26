import os
import json
import asyncio
from dotenv import load_dotenv

from fastapi import FastAPI, WebSocket, Request, Response
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware

from loguru import logger
from pipecat.frames.frames import LLMMessagesFrame, EndFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.services.sarvam.stt import SarvamSTTService
from pipecat.services.sarvam.tts import SarvamTTSService
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.audio.vad.silero import SileroVADAnalyzer

load_dotenv(override=True)

logger.info("Starting voice agent server")

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root():
    return {"message": "Voice Agent Server is running with Pipecat!"}


@app.api_route("/twiml", methods=["GET", "POST"])
async def twiml_response():
    """Returns TwiML telling Twilio to connect via WebSocket."""
    server_url = os.getenv("SERVER_URL", "")
    if not server_url:
        logger.error("SERVER_URL not set in .env")
        return Response("Error: SERVER_URL not set", status_code=500)

    ws_url = server_url.replace("http://", "ws://").replace("https://", "wss://")
    ws_url = f"{ws_url}/media-stream"

    twiml = f"""<?xml version="1.0" encoding="UTF-8"?>
    <Response>
        <Say>Please wait while we connect you to our AI tutor.</Say>
        <Connect>
            <Stream url="{ws_url}" />
        </Connect>
    </Response>"""
    return Response(content=twiml, media_type="text/xml")


@app.websocket("/media-stream")
async def websocket_endpoint(websocket: WebSocket):
    """Handles the WebSocket connection from Twilio."""
    await websocket.accept()
    
    # 1. Wait for the 'start' event from Twilio to get the stream_sid
    data = await websocket.receive_text()
    start_msg = json.loads(data)
    if start_msg.get('event') != 'start':
        logger.warning(f"Expected Twilio start event, got: {start_msg}")
        await websocket.close()
        return
        
    stream_sid = start_msg['start']['streamSid']
    logger.info(f"Started Twilio Media Stream: {stream_sid}")

    # 2. Configure Pipecat Transport
    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_out_enabled=True,
            add_wav_header=False,
            vad_enabled=True,
            vad_analyzer=SileroVADAnalyzer(),
            vad_audio_passthrough=True,
            serializer=TwilioFrameSerializer(stream_sid),
        ),
    )

    # 3. Configure AI Services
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

    llm = OpenAILLMService(
        api_key=os.getenv("OPENAI_API_KEY"), 
        model="gpt-5-nano-2025-08-07"
    )

    # 4. Context & Identity
    messages = [
        {
            "role": "system",
            "content": """You are an expert conversational AI tutor. Keep your answers brief and concise. The user relies on listening to you over the phone, so avoid formatting like markdown or lists. Start by greeting the student warmly.""",
        },
    ]
    context = LLMContext(messages)
    context_aggregator = LLMContextAggregatorPair(context)

    # 5. Build Pipeline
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
        logger.info("Student connected")
        # Kick off the conversation
        messages.append(
            {"role": "system", "content": "The user just connected over the phone. Please greet them concisely."}
        )
        await task.queue_frames([context_aggregator.user().get_context_frame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Student disconnected")
        await task.queue_frames([EndFrame()])
        await task.cancel()

    # 6. Run Pipeline
    runner = PipelineRunner(handle_sigint=False)
    
    # We must push the start message we consumed earlier, or handle it properly.
    # Actually, Pipecat Twilio examples usually consume the start event and then run the runner
    # The Pipecat runner takes over the websocket immediately.
    try:
        await runner.run(task)
    except Exception as e:
        logger.error(f"Pipeline error: {e}")
    finally:
        logger.info(f"Finished pipeline for stream: {stream_sid}")

@app.websocket("/ws_browser")
async def websocket_browser_endpoint(websocket: WebSocket):
    """Handles standard WebSocket connections from a web browser."""
    await websocket.accept()
    logger.info("Browser connected to /ws_browser")
    
    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_out_enabled=True,
            add_wav_header=False,
            vad_enabled=True,
            vad_analyzer=SileroVADAnalyzer(),
            vad_audio_passthrough=True,
            serializer=ProtobufFrameSerializer(),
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

    llm = OpenAILLMService(
        api_key=os.getenv("OPENAI_API_KEY"), 
        model="gpt-4o"
    )

    messages = [
        {
            "role": "system",
            "content": "You are an expert conversational AI tutor. Keep your answers brief and concise. Start by greeting the student warmly.",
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
        logger.info("Browser audio client connected")
        await task.queue_frames([context_aggregator.user().get_context_frame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Browser client disconnected")
        await task.queue_frames([EndFrame()])
        await task.cancel()

    runner = PipelineRunner(handle_sigint=False)
    
    try:
        await runner.run(task)
    except Exception as e:
        logger.error(f"Browser Pipeline error: {e}")
    finally:
        logger.info("Finished pipeline for browser client")
