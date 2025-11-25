import json
import aiohttp
import requests

from task.clients.base import BaseClient
from task.constants import DIAL_ENDPOINT
from task.models.message import Message
from task.models.role import Role


class CustomDialClient(BaseClient):
    """
    Custom DIAL client implementation using raw HTTP requests.
    Uses `requests` for synchronous calls and `aiohttp` for async streaming.
    """
    _endpoint: str

    def __init__(self, deployment_name: str):
        super().__init__(deployment_name)
        self._endpoint = DIAL_ENDPOINT + f"/openai/deployments/{deployment_name}/chat/completions"

    def get_completion(self, messages: list[Message]) -> Message:
        # Create headers with API key and content type
        headers = {
            "api-key": self._api_key,
            "Content-Type": "application/json"
        }

        # Create request body with messages
        request_data = {
            "messages": [msg.to_dict() for msg in messages]
        }

        # Make POST request
        response = requests.post(
            url=self._endpoint,
            headers=headers,
            json=request_data
        )

        # Check for HTTP errors
        if response.status_code != 200:
            raise Exception(f"HTTP {response.status_code}: {response.text}")

        # Parse response JSON
        response_json = response.json()

        # Check if choices exist
        if not response_json.get("choices"):
            raise Exception("No choices in response found")

        # Get content from response
        content = response_json["choices"][0]["message"]["content"] or ""
        print(f"AI: {content}")

        return Message(role=Role.AI, content=content)

    async def stream_completion(self, messages: list[Message]) -> Message:
        # Create headers with API key and content type
        headers = {
            "api-key": self._api_key,
            "Content-Type": "application/json"
        }

        # Create request body with messages and stream flag
        request_data = {
            "stream": True,
            "messages": [msg.to_dict() for msg in messages]
        }

        # Collect content snippets
        contents = []

        # Create aiohttp session and make request
        async with aiohttp.ClientSession() as session:
            async with session.post(
                url=self._endpoint,
                headers=headers,
                json=request_data
            ) as response:
                # Check for HTTP errors
                if response.status != 200:
                    error_text = await response.text()
                    raise Exception(f"HTTP {response.status}: {error_text}")

                print("AI: ", end="", flush=True)

                # Read streaming response line by line
                async for line in response.content:
                    line_str = line.decode("utf-8").strip()

                    # Skip empty lines
                    if not line_str:
                        continue

                    # Check if line starts with 'data: '
                    if not line_str.startswith("data: "):
                        continue

                    # Extract JSON data (remove 'data: ' prefix)
                    data_str = line_str[6:]

                    # Check for stream end marker
                    if data_str == "[DONE]":
                        break

                    # Parse JSON chunk
                    try:
                        chunk = json.loads(data_str)
                    except json.JSONDecodeError:
                        continue

                    # Extract content from chunk
                    content_piece = self._get_content_snippet(chunk)
                    if content_piece:
                        print(content_piece, end="", flush=True)
                        contents.append(content_piece)

        # Print newline after streaming completes
        print()

        # Join all content pieces
        full_content = "".join(contents)
        return Message(role=Role.AI, content=full_content)

    def _get_content_snippet(self, chunk: dict) -> str | None:
        """Extract content snippet from a streaming chunk."""
        choices = chunk.get("choices", [])
        if not choices:
            return None

        delta = choices[0].get("delta", {})
        return delta.get("content")
