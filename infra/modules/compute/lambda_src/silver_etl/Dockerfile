# TRE-26 Silver ETL Lambda 컨테이너 이미지
#
# pyiceberg + pyarrow는 압축 해제 시 Zip Lambda의 250MB 한도를 넘기
# 때문에 컨테이너 이미지(최대 10GB)로 배포한다. AWS 공식 Lambda Python
# 베이스 이미지를 써서 Runtime Interface Client를 별도로 신경 쓸 필요가
# 없게 한다.
FROM public.ecr.aws/lambda/python:3.12

COPY requirements.txt ${LAMBDA_TASK_ROOT}
RUN pip install --no-cache-dir -r requirements.txt --target "${LAMBDA_TASK_ROOT}"

COPY handler.py ${LAMBDA_TASK_ROOT}
COPY subset_replacement.py ${LAMBDA_TASK_ROOT}
COPY rebuild_artifacts.py ${LAMBDA_TASK_ROOT}
COPY ops_log.py ${LAMBDA_TASK_ROOT}

CMD ["handler.handler"]
