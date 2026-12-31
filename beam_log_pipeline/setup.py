import setuptools

setuptools.setup(
    name="logpipe",
    version="1.0.0",
    packages=setuptools.find_packages(exclude=["tests"]),
    install_requires=["scikit-learn==1.5.2", "joblib>=1.3", "numpy", "google-cloud-firestore>=2.11"],
)
