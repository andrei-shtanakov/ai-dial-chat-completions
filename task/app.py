import asyncio

from task.clients.client import DialClient
from task.clients.custom_client import CustomDialClient
from task.constants import DEFAULT_SYSTEM_PROMPT
from task.models.conversation import Conversation
from task.models.message import Message
from task.models.role import Role

# Default model to use
DEFAULT_MODEL = "gpt-4o"


async def start(stream: bool) -> None:
    """
    Main chat loop that handles user interaction with the DIAL API.

    Args:
        stream: If True, use streaming completion; otherwise use regular completion.
    """
    # Create client instance (choose DialClient or CustomDialClient)
    # Using DialClient (official aidial-client library)
    # client = DialClient(deployment_name=DEFAULT_MODEL)
    # Alternative: Using CustomDialClient (raw HTTP)
    client = CustomDialClient(deployment_name=DEFAULT_MODEL)

    # Create conversation to store chat history
    conversation = Conversation()

    # Get system prompt from user or use default
    print("Provide System prompt or press 'enter' to continue.")
    system_input = input("> ").strip()
    system_prompt = system_input if system_input else DEFAULT_SYSTEM_PROMPT

    # Add system message to conversation
    system_message = Message(role=Role.SYSTEM, content=system_prompt)
    conversation.add_message(system_message)

    print("\nType your question or 'exit' to quit.")

    # Main chat loop
    while True:
        # Get user input
        user_input = input("> ").strip()

        # Check for exit command
        if user_input.lower() == "exit":
            print("Exiting the chat. Goodbye!")
            break

        # Skip empty input
        if not user_input:
            continue

        # Add user message to conversation history
        user_message = Message(role=Role.USER, content=user_input)
        conversation.add_message(user_message)

        # Get AI response based on stream parameter
        try:
            if stream:
                ai_message = await client.stream_completion(conversation.get_messages())
            else:
                ai_message = client.get_completion(conversation.get_messages())

            # Add AI response to conversation history
            conversation.add_message(ai_message)
        except Exception as e:
            print(f"Error: {e}")

        print()


if __name__ == "__main__":
    asyncio.run(start(stream=True))
