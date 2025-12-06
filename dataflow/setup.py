import setuptools

setuptools.setup(
    name='rag-vectorizer-pipeline',
    version='1.0.0',
    install_requires=[
        # 鎖定一個穩定且兼容的版本
        'apache-beam[gcp]==2.53.0', 
        'google-cloud-aiplatform>=1.38.0',
        'gcsfs>=2024.1.0',
        'langchain>=0.1.0',
    ],
    packages=setuptools.find_packages(),
)
