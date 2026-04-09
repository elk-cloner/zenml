from zenml import pipeline, step
from zenml.config import DockerSettings

docker_settings = DockerSettings(python_package_installer="pip")


@step
def load_data() -> list:
    return [1, 2, 3, 4, 5]


@step
def process_data(data: list) -> list:
    return [x * 2 for x in data]


@step
def train_model(data: list) -> float:
    return sum(data) / len(data)


@pipeline(settings={"docker": docker_settings})
def ray_test_pipeline():
    data = load_data()
    processed = process_data(data)
    train_model(processed)


if __name__ == "__main__":
    ray_test_pipeline()
