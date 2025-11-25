from aidial_client import Dial, AsyncDial

from task.clients.base import BaseClient
from task.constants import DIAL_ENDPOINT
from task.models.message import Message
from task.models.role import Role


class DialClient(BaseClient):
    """
    DIAL client implementation using the official `aidial-client` library.
    Uses `Dial` for synchronous calls and `AsyncDial` for async streaming.
    """

    def __init__(self, deployment_name: str):
        super().__init__(deployment_name)
        # Create synchronous Dial client
        self._client = Dial(
            base_url=DIAL_ENDPOINT,
            api_key=self._api_key
        )
        # Create asynchronous AsyncDial client
        self._async_client = AsyncDial(
            base_url=DIAL_ENDPOINT,
            api_key=self._api_key
        )

    def get_completion(self, messages: list[Message]) -> Message:
        # Convert messages to dict format for API
        messages_dict = [msg.to_dict() for msg in messages]

        # Create chat completion request
        response = self._client.chat.completions.create(
            deployment_name=self._deployment_name,
            messages=messages_dict,
            stream=False
        )

        # Check if choices exist in response
        if not response.choices:
            raise Exception("No choices in response found")

        # Get content from response
        content = response.choices[0].message.content or ""
        print(f"AI: {content}")

        return Message(role=Role.AI, content=content)

    async def stream_completion(self, messages: list[Message]) -> Message:
        # Convert messages to dict format for API
        messages_dict = [msg.to_dict() for msg in messages]

        # Create streaming chat completion request
        chunks = await self._async_client.chat.completions.create(
            deployment_name=self._deployment_name,
            messages=messages_dict,
            stream=True
        )

        # Collect content from all chunks
        contents = []
        print("AI: ", end="", flush=True)

        async for chunk in chunks:
            if chunk.choices and chunk.choices[0].delta.content:
                content_piece = chunk.choices[0].delta.content
                print(content_piece, end="", flush=True)
                contents.append(content_piece)

        # Print newline after streaming completes
        print()

        # Join all content pieces
        full_content = "".join(contents)
        return Message(role=Role.AI, content=full_content)
