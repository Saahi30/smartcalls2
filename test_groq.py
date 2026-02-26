import asyncio
import os
from dotenv import load_dotenv
from pipecat.services.groq import GroqLLMService
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.task import PipelineTask
from pipecat.pipeline.runner import PipelineRunner
from pipecat.frames.frames import LLMMessagesFrame, TextFrame
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.processors.aggregators.llm_context import LLMContext

load_dotenv(override=True)

class OutputPrinter:
    async def process_frame(self, frame, direction):
        if isinstance(frame, TextFrame):
            print(f"OUTPUT: {frame.text}")
        return frame

async def main():
    llm = GroqLLMService(
        api_key=os.getenv("GROQ_API_KEY"),
        model="llama-3.3-70b-versatile"
    )
    
    messages = [{"role": "user", "content": "Hello!"}]
    
    async def run():
        async for frame in llm.process_frame(LLMMessagesFrame(messages), "downstream"):
            if isinstance(frame, TextFrame):
                print(f"LLM OUTPUT: {frame.text}")

    await run()

if __name__ == "__main__":
    asyncio.run(main())
