import uuid

import gradio as gr


# --------------------------------------------------
# Gradio UI
# --------------------------------------------------

def launch_ui(fn):

    # Launch Gradio application
    demo = gr.ChatInterface(
        fn=fn,
        additional_inputs=[
            gr.Textbox(
                value=str(uuid.uuid4()),
                visible=False
            )
        ],
        cache_examples=False,
        title="FinOps Agent",
        description="Help you optimize your cloud cost",
        chatbot=gr.Chatbot(show_label=False),
    )

    demo.launch(
        theme=gr.themes.Base(),
        share=True
    )