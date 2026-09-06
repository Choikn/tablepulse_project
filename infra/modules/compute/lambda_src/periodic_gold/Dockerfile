FROM public.ecr.aws/lambda/python:3.12

COPY infra/modules/compute/lambda_src/periodic_gold/requirements.txt ${LAMBDA_TASK_ROOT}/requirements.txt
RUN pip install --no-cache-dir -r ${LAMBDA_TASK_ROOT}/requirements.txt

# Build context is the repository root. The Lambda adapter and CLI therefore
# import the exact same Periodic Gold orchestration implementation.
COPY backend ${LAMBDA_TASK_ROOT}/backend

CMD ["backend.app.periodic_gold_lambda.handler"]
