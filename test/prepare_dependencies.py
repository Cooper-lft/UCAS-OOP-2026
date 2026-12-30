"""从 Maven 发布包提取实验依赖，供 ACK 锁和消息转发实验使用。"""

from pathlib import Path, PurePosixPath
import tarfile


def prepare_dependencies() -> Path:
    """返回第三方 JAR 目录。需要先执行 Maven package 生成服务端发布包。"""
    test_directory = Path(__file__).resolve().parent
    project = test_directory.parent
    archive = project / 'ripple-server/target/ripple-server-publish.tar.gz'
    if not archive.is_file():
        raise FileNotFoundError(f'请先在项目根目录执行 mvn -DskipTests package，缺少 {archive}')
    info = archive.stat()
    library = test_directory / 'target' / f'lib-{info.st_mtime_ns}-{info.st_size}'
    ready = library / '.ready'
    if ready.is_file():
        return library
    library.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive, 'r:gz') as package:
        for entry in package.getmembers():
            path = PurePosixPath(entry.name)
            if (entry.isfile() and path.parent == PurePosixPath('lib')
                    and path.suffix == '.jar' and not path.name.startswith('ripple-')):
                # 仅写入包中的文件名，Ripple 本身从当前项目源码编译。
                with package.extractfile(entry) as source:
                    (library / path.name).write_bytes(source.read())
    ready.touch()
    return library


if __name__ == '__main__':
    print(prepare_dependencies())
