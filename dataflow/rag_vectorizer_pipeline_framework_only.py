import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from google.cloud import aiplatform
import os
import glob
# 從 LangChain 導入文本分割器 (Text Splitter)
from langchain.text_splitter import RecursiveCharacterTextSplitter 

# --- 配置參數 ---
# 請替換為您創建的 Bucket 名稱
PROJECT_ID = "de-rag-pipe-sj"
REGION = "us-central1"
INPUT_BUCKET_PATH = "gs://rag-input-docs-MY_UNIQUE_STRING/input/*" 
VECTOR_SEARCH_INDEX_ID = "rag_knowledge_index" # 暫定，之後會在 Vertex AI 創建

# 初始化 Vertex AI 客戶端
aiplatform.init(project=PROJECT_ID, location=REGION)

# --- 核心 PTransform 類別 ---

class ReadAndSplit(beam.DoFn):
    """從 CS 讀取文件並將內容分割成文本塊 (Chunks)"""
    def start_bundle(self):
        # 初始化文本分割器
        self.text_splitter = RecursiveCharacterTextSplitter(
            chunk_size=1000, 
            chunk_overlap=100 
        )
        
    def process(self, file_path_uri):
        # 實際 Dataflow 程式碼應使用 gsutil 或內建的 Beam I/O
        # 這裡為了模擬，假設我們已經獲取文件內容
        
        # 1. 讀取文件內容 (在實際運行中，這部分需要處理文件下載)
        # 假設 content 已經是文件的全部文本
        content = f"Simulated content from {file_path_uri}. This content will be split into chunks."

        # 2. 分割文本
        chunks = self.text_splitter.split_text(content)
        
        # 3. 輸出 (文件路徑, 文本塊, 塊索引)
        for i, chunk in enumerate(chunks):
            yield (file_path_uri, chunk, i)

class Vectorize(beam.DoFn):
    """將文本塊轉換為向量 (Embeddings)"""
    def start_bundle(self):
        # 這是 Vertex AI 提供的預訓練 Embedding 模型
        self.embedding_model = aiplatform.get_embedding_model(
            model="text-embedding-004" # 選擇一個高效能的 Embedding 模型
        )

    def process(self, element):
        file_path, chunk_text, chunk_index = element
        
        # 1. 呼叫 Vertex AI 進行向量化
        embeddings = self.embedding_model.get_embeddings(
            texts=[chunk_text]
        )
        
        # 2. 輸出 (文本塊, 向量, 元數據)
        yield {
            "text": chunk_text,
            "vector": embeddings[0].values,
            "metadata": {
                "source": file_path,
                "chunk_index": chunk_index,
            }
        }

class WriteToVectorSearch(beam.DoFn):
    """寫入 Vertex AI Vector Search"""
    def process(self, element):
        # 這是實際寫入 Vertex AI Vector Search 的地方
        # 由於 Vertex AI Vector Search 的寫入通常透過批量導入 (Batch Import)
        # 我們在這裡僅模擬輸出，實際的 Beam 管道將寫入 CS 作為中間結果
        print(f"Prepared vector for chunk index: {element['metadata']['chunk_index']}")
        
        # 實際寫入邏輯：將 element 轉換為 JSON 格式，寫入 CS 暫存區，供後續批量導入使用
        yield element 

def run_pipeline():
    options = PipelineOptions(
        runner='DataflowRunner',
        project=PROJECT_ID,
        region=REGION, 
        staging_location='gs://rag-df-temp-MY_UNIQUE_STRING/staging',
        temp_location='gs://rag-df-temp-MY_UNIQUE_STRING/temp',
        # 使用賦予 Editor 權限的服務帳號
        service_account_email='data-pipeline-sa@de-rag-pipe-sj.iam.gserviceaccount.com'
    )

    with beam.Pipeline(options=options) as p:
        # 1. 讀取 CS 中所有符合路徑的文件名
        file_paths = p | 'Find File Paths' >> beam.Create([INPUT_BUCKET_PATH])
        
        # 2. 讀取、分塊、向量化
        vectors = file_paths | 'Read & Split' >> beam.FlatMap(ReadAndSplit()) \
                               | 'Vectorize' >> beam.ParDo(Vectorize())
        
        # 3. 寫入知識庫 (寫入中間 CS 暫存，供 Vector Search 批量導入)
        vectors | 'Write to Vector Search Input' >> beam.ParDo(WriteToVectorSearch())


if __name__ == '__main__':
    run_pipeline()
    
