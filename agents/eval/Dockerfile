# Runner of the agents' evaluations: langfuse_gate.py for the data agents' deploy pipeline, and run_eval.py in agent
# mode by hand.
# The llm and down modes need generator/knowledge and chart/prompts, which the image does not copy.
FROM python:3.13-slim
RUN pip install --no-cache-dir langfuse==5.0.3
WORKDIR /eval
COPY dataset.jsonl run_eval.py langfuse_gate.py test_run_eval.py ./
RUN python test_run_eval.py   # the scoring itself is checked before the image can gate anything
ENTRYPOINT ["python"]
