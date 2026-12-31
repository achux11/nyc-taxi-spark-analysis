import setuptools

setuptools.setup(
    name="logpipe",
    version="1.0.0",
    packages=setuptools.find_packages(exclude=["tests"]),
    install_requires=["scikit-learn>=1.3", "joblib>=1.3", "numpy"],
)
