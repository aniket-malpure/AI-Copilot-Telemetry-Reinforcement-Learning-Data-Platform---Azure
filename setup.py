from setuptools import setup, find_packages

setup(
    name="copilot-telemetry-rl-platform",
    version="1.0.0",
    packages=find_packages(),
    python_requires=">=3.10",
    install_requires=open("requirements.txt").read().splitlines(),
)
