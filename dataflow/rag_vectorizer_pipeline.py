import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from google.cloud import aiplatform
import os
import io # 新增，用於處理文件的 BytesIO
import tempfile
from langchain.text_splitter import RecursiveCharacterTextSplitter 
# 導入 gcsfs 以直接處理 Cloud Storage 文件
import gcsfs 

# --- 配置參數 ---
# 請替換為您創建的 Bucket 名稱 (從步驟二中獲取)
PROJECT_ID = "de-rag-pipe-sj"
REGION = "us-central1"
# 確保您的 Bucket 名稱是唯一的
INPUT_BUCKET_PATH = "gs://rag-input-docs-MY_UNIQUE_STRING/input" 
DATAFLOW_TEMP_BUCKET = "gs://rag-df-temp-MY_UNIQUE_STRING"

# 初始化 Vertex AI 客戶端
aiplatform.init(project=PROJECT_ID, location=REGION)

# --- 核心 PTransform 類別 ---

class FindFiles(beam.DoFn):
    """從 CS 路徑讀取所有文件的 URI"""
    def process(self, input_path):
        fs = gcsfs.GCSFileSystem()
        # 遍歷 INPUT_BUCKET_PATH 下的所有文件
        for file_uri in fs.ls(input_path, detail=False):
            yield f"gs://{file_uri}"


class ReadAndSplit(beam.DoFn):
    """讀取 CS 文件，分割成文本塊 (Chunks)"""
    def start_bundle(self):
        # 初始化文本分割器
        self.text_splitter = RecursiveCharacterTextSplitter(
            chunk_size=1000, 
            chunk_overlap=100,
            separators=["\n\n", "\n", " ", ""], # 使用多種分隔符號確保分割邏輯
        )
        self.fs = gcsfs.GCSFileSystem()
        
    def process(self, file_uri):
        # 1. 下載並讀取文件內容
        try:
            with self.fs.open(file_uri, 'rb') as f:
                # 這裡假設文件是純文本 (TXT/MD)，如果是 PDF 則需要額外的解析庫
                content = f.read().decode('utf-8') 
        except Exception as e:
            # 處理文件讀取錯誤，例如編碼問題
            print(f"Error reading file {file_uri}: {e}")
            return
            
        # 2. 分割文本
        chunks = self.text_splitter.split_text(content)
        
        # 3. 輸出 (文件路徑, 文本塊, 塊索引)
        for i, chunk in enumerate(chunks):
            yield (file_uri, chunk, i)

class Vectorize(beam.DoFn):
    """將文本塊轉換為向量 (Embeddings)"""
    def start_bundle(self):
        # 這是 Vertex AI 提供的預訓練 Embedding 模型
        self.embedding_model = aiplatform.models.EmbeddingModel.from_pretrained(
            model_name="text-embedding-004" 
        )
        # 設置批量處理大小，以提高 API 調用效率
        self.batch_size = 50 
        self.texts_to_embed = []

    def process(self, element):
        # 將數據放入緩衝區
        self.texts_to_embed.append(element)
        
        # 當緩衝區滿時，執行批量 API 呼叫
        if len(self.texts_to_embed) >= self.batch_size:
            self._flush_buffer()
    
    def finish_bundle(self):
        # 處理剩餘的數據
        if self.texts_to_embed:
            self._flush_buffer()

    def _flush_buffer(self):
        if not self.texts_to_embed:
            return

        texts = [item[1] for item in self.texts_to_embed] # 文本塊
        
        # 呼叫 Vertex AI 進行批量向量化
        try:
            embeddings_result = self.embedding_model.batch_embed_text(texts=texts)
            
            # 將向量結果與原始數據組合
            for i, item in enumerate(self.texts_to_embed):
                file_path, chunk_text, chunk_index = item
                vector = embeddings_result[i].values
                
                # 輸出 JSON 格式，準備寫入 CS
                yield {
                    "id": f"{os.path.basename(file_path)}_{chunk_index}",
                    "text": chunk_text,
                    "embedding": vector,
                    "metadata": {
                        "source": file_path,
                        "chunk_index": chunk_index,
                    }
                }
        except Exception as e:
            print(f"Error during batch embedding: {e}")

        # 清空緩衝區
        self.texts_to_embed = []

def run_pipeline():
    options = PipelineOptions(
        runner='DataflowRunner',
        project=PROJECT_ID,
        region=REGION, 
        staging_location=f'{DATAFLOW_TEMP_BUCKET}/staging',
        temp_location=f'{DATAFLOW_TEMP_BUCKET}/temp',
        # Dataflow Worker 需要安裝額外的依賴
        setup_file='./setup.py', 
        # 使用賦予 Editor 權限的服務帳號
        service_account_email='data-pipeline-sa@de-rag-pipe-sj.iam.gserviceaccount.com'
    )

    with beam.Pipeline(options=options) as p:
        # 1. 查找所有輸入文件路徑
        file_paths = p | 'Initial Path' >> beam.Create([INPUT_BUCKET_PATH]) \
                       | 'Find File URIs' >> beam.FlatMap(FindFiles())
        
        # 2. 讀取、分塊、向量化
        vectors = file_paths | 'Read & Vectorize' >> (
            beam.FlatMap(ReadAndSplit()) 
            | 'Batch Vectorize' >> beam.ParDo(Vectorize())
        )
        
        # 3. 寫入知識庫輸入檔 (JSON Line 格式，供 Vector Search 批量導入)
        # Dataflow 的最佳實踐是將結果寫入 CS，然後讓 Vector Search 服務讀取
        vectors | 'Write to Vector Search Input' >> beam.io.WriteToText(
            file_path_prefix=f'{DATAFLOW_TEMP_BUCKET}/vector_search_input/vectors',
            file_name_suffix='.jsonl',
            shard_name_template='', # 確保單一檔案輸出，若資料量大可移除
            # 必須將字典轉換為 JSON 字串
            coder=beam.coders.ToStringCoder() 
        )


if __name__ == '__main__':
    # 這裡只用於本地測試，正式運行將由 Dataflow Runner 接管
    run_pipeline()