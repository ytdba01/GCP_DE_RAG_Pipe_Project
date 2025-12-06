# 使用 Dataflow Python SDK 映像檔作為基礎
# 鎖定 Python 3.10 版本
FROM gcr.io/cloud-dataflow/python/3.10/sdk-byobu:2.53.0 

# 設定工作目錄
WORKDIR /app

# 將 setup.py 和 Dataflow 程式碼複製到容器中
# setup.py 必須在 Dataflow 腳本的父目錄中運行
COPY setup.py /app/
COPY rag_vectorizer_pipeline.py /app/

# 安裝 Dataflow 腳本及其所有依賴項
RUN pip install --no-cache-dir .

# 設定 Dataflow 啟動點
# ENTRYPOINT 必須指向您的腳本模組和運行函數
ENV FLEX_TEMPLATE_PYTHON_SETUP_FILE="./setup.py"
ENV FLEX_TEMPLATE_PYTHON_MAIN_FILE="rag_vectorizer_pipeline.py"

# 定義容器啟動時執行的命令，以便 Dataflow 服務能夠運行它
ENTRYPOINT ["/opt/apache/beam/boot", "python3", "./rag_vectorizer_pipeline.py"]