# Paralix

Paralix 负责单节点并行。一次 `Processor` 调用接收容器或生成器，输入结束后排空在途项，默认按原始索引返回。每个 Worker 一次执行一项，交回后即可再次领取。完整语义见 [Processor](doc/theory/processor.md) 和 [DataPool](doc/theory/data_pool.md)。

## 接口

| 用途 | C++20 | Python 3.12 及以上 |
| --- | --- | --- |
| 固定入口 | `paralix::Processor(fn, backend)` | `paralix.Processor(fn, backend)` |
| 交替调用多个入口 | `FunctionModule<R(Row)>` 或 `FunctionModule<S1, S2, ...>` 登记入口，`prepare()` 固定表，`runtime.call(f, row)` 构造单项 | `FunctionModule.add(name, fn)` 注册可调用对象，`prepare()` 后用 `runtime.call(name, *args, **kwargs)` 构造单项 |
| 结果交付 | `processor(inputs)` 或 `processor.for_each(inputs, receive)` | `processor(inputs)` 或 `processor(inputs, receive=receive)` |
| 自然耗时 | `processor.on_timing = callback` | `Processor(fn, backend, on_timing=callback)` |
| 执行资源 | `backend::Serial`、`Native`、`OpenMP`、`Custom`，嵌入 Python 时也可选 `ThreadPool`、`ProcessPool` | `Serial`、`Native`、`OpenMP`、`ThreadPool`、`ProcessPool`、`Custom` |

多入口时将准备好的 Runtime 传给 Processor，输入项必须来自该表。Python 可调用对象可以包含已绑定的 C++ 函数。在进程后端，每个子进程必须能取得整张表。C++ 和 Python 默认使用 `fork`，要求主线程从单线程宿主派生。Jupyter 内核的本地池跳过线程计数，仍须确保派生安全。`spawn` 和 `forkserver` 需要可在目标进程恢复的入口。详见[进程启动条件](doc/theory/backend/python.md#进程如何取得入口)。

C++ 多签名模块用 `module.add<N>(name, fn)` 指定第 `N` 个签名。`N` 从零开始，和登记后取得的入口编号 `f` 含义不同。`runtime.call(f, Module::Arguments(std::in_place_index<N>, ...))` 选择入口并携带该签名的参数元组。成功值是 `Module::Value` 的第 `N` 个分支，`void` 对应 `std::monostate`。准备后的表固定，后续登记只影响新的表。

默认返回列表或向量。`receive(i, result)` 只负责接管结果，返回后该名额即可复用。后续处理由接收方自行安排。共享内存中的多个成员可能并发调用接收方。ProcessPool 由原生线程独立登记各进程的完整结果，另一个线程逐项解码并交付，交接前的本地编码失败由发送方直接报告。回调应及时返回，避免等待其他结果。

C++ 使用 `FunctionResult<R>` 的成功或失败分支。独立 Python 接口用 `(True, value)` 和 `(False, TaskFailure)`，成功返回的 `TaskFailure` 仍是业务值。Paralance 和 Submitpp 保留各自的公共结果表示。

**开启 `fail_fast` 后，任何阶段的任何失败都立即终止整次执行，包括实参和返回值转换失败。** 默认关闭时，普通单项失败留在原位置，其余项继续执行。逐项超时始终终止整次执行。停止后，清理结束再向调用方传播异常。无法强制中断的用户函数或生成器可能推迟返回。详见 [Processor 停止规则](doc/theory/processor.md#失败超时与停止)。

`on_timing(i, ns)` 在交回结果时报告输入位置和 Worker 记录的纳秒数，包括 Worker 接手后的普通失败和触发停止的单项失败。交接前的转换或编码失败不触发计时回调。回调可能并发，不能依赖返回顺序。未启用时不读取耗时计时器。逐项超时独立使用开始许可和完成证据，详见[自然耗时](doc/theory/invocation.md#自然耗时)。

`Custom` 的 C++ 接口用 `run(consume, fail)` 组织成员。Python 接口用 `Custom(parallelism, executor_factory, process_start_method=...)` 提供线程或进程资源。进程执行器须能同时启动声明数量的成员，并在各轮之间保留这些进程及其连接，约定见 [Custom](doc/theory/backend/custom.md)。

## 构建与接入

仅用 C++ 时包含 `<paralix/paralix.hpp>`，链接 `Paralix::paralix`。使用 OpenMP 的编译单元还需链接 `OpenMP::OpenMP_CXX`。CMake 可用 `add_subdirectory` 或 `find_package(Paralix 0.5 CONFIG REQUIRED)`。

嵌入 Python 时另行包含 `<paralix/backend/python.hpp>`，链接 pybind11 和解释器，确保可导入本版本的 `paralix`。调用端持有 GIL 进入 Python 池接口，解释器须活到池及其所有对象释放之后。跨进程的 C++ 调用器和数据须能经 pybind11 转换。临时包装的原生函数无法依靠父进程地址在 `spawn` 或 `forkserver` 下重建，所选入口须可在子进程恢复。

包含上述嵌入头文件后，C++ 的 `Processor` 和 `serve` 在等待团队期间释放外层 GIL。适配器在取得、使用和销毁类型中可识别的 Python 对象时持有 GIL。若 Python 对象隐藏在闭包或自定义结构中，可设置 `backend.hold_gil = true`，也可在访问处自行取得 GIL。调用方须持有 GIL 创建和释放含 Python 引用的绑定与结果。

C++ 通过进程池执行多签名 Runtime 时，参数与返回值同时携带分支编号。同型分支和 `void` 分支保留原编号。纯原生数据的读取、调用和接收可释放 GIL。可能阻塞的原生读写应自行缩小持锁范围。

### Python 安装与增量开发

普通安装使用 `python -m pip install .`。安装后用 `python -m paralix --cmakedir` 查询 `Paralix_DIR`，用 `paralix.get_include()` 查询头文件目录。

在开发环境中准备好 C++20 编译器、CMake 3.20 及以上版本和 Ninja 或 Make，从仓库根目录执行一次可编辑安装。

```sh
python -m pip install "scikit-build-core>=1.1" "setuptools-scm>=9.2" "pybind11>=2.13"
python -m pip install --no-build-isolation -e .
```

已有 `.py` 文件直接从源码目录加载。修改 C++ 源码或头文件后，在独立进程中运行以下命令，增量编译并更新扩展和已安装的头文件。

```sh
python -c "from importlib.util import find_spec; find_spec('paralix').loader.rebuild()"
```

更新后重启正在使用扩展的 Python 进程或 Jupyter 内核。新增文件、修改包映射、依赖或安装规则后，重新执行可编辑安装。公开头文件有变动时，还需重建使用它们的 Submitpp、Paralance 和外部 C++ 模块。

可编辑安装在 `build/scikit/` 保留构建缓存，在 `build/scikit-install/` 保存安装产物。导入时关闭自动编译。共享文件系统上请在启动作业前完成重建。多个环境共用同一源码树时，用 pip 的 `-Cbuild-dir=...` 和 `-Ceditable.rebuild-dir=...` 为各环境指定独立的专用目录。

### 直接使用 CMake

仅使用 C++ 时，默认构建只需要 C++ 工具链和 CMake。以下命令同时构建 Python 扩展。

```sh
cmake -S . -B build/native -DPARALIX_PYTHON=ON \
    -DPython_EXECUTABLE="$(python -c 'import sys; print(sys.executable)')" \
    -Dpybind11_DIR="$(python -m pybind11 --cmakedir)" \
    -DCMAKE_INSTALL_PREFIX="$PWD/build/install"
cmake --build build/native
cmake --install build/native
```

可将 `build/native/python` 加入 `PYTHONPATH` 直接使用构建产物，或使用安装前缀 `build/install`。两种情况下，`python -m paralix --cmakedir` 都指向对应的 CMake 配置目录。安装后的 `Paralix_DIR` 是 `build/install/paralix/cmake`。

`PARALIX_OPENMP` 控制 Python 扩展的 OpenMP 支持。默认 `AUTO` 自动检测，`ON` 要求配置阶段找到 OpenMP，`OFF` 关闭链接。直接构建可传 `-DPARALIX_OPENMP=ON`，pip 安装可传 `-Ccmake.define.PARALIX_OPENMP=ON`。C++ 使用方自行链接 `OpenMP::OpenMP_CXX`。

### 版本与分发

版本采用 CalVer，发布标签为 `vYYYY.M.D`，同日后续版本追加 `.1`、`.2` 等序号。Python 构建使用 setuptools-scm 的 `calver-by-date` 规则，CMake 从构建后端取得数字版本。运行 `python -m build` 先生成 sdist，再从 sdist 构建 wheel，归档中的 `PKG-INFO` 固定版本。

直接使用 CMake 时可传 `-DPARALIX_VERSION=YYYY.M.D`，默认优先读取 sdist 版本或当前提交的发布标签。普通源码副本缺少版本元数据时，两个构建入口均采用 UTC 日期，可用 `SOURCE_DATE_EPOCH` 固定时间。

## 宿主迁移

- 按[宿主接入约定](doc/theory/processor.md#外部库怎样接入)调用 `paralix::serve(backend, run, runtime, take, receive, ready)`。`take()` 交出 `(i, f, row)`，固定 C++ 函数用 `f = 0`，`receive(i, result, ns)` 按原位置接管结果和可选耗时。
- Paralance 保留 Planner 的成本选择、输入适配、记录和进度。所有成员从 Planner 领取，执行状态沿用宿主的 Execution。
- Submitpp 保留映像、通信、跨节点额度和失败回执。普通入口通过 `paralix::serve` 或 Python 执行器持续领取。多阶段节点入口在团队外调用各阶段，和普通 Worker 互斥使用团队。
- 先构建 Paralix，再重建 Submitpp、Paralance 及外部成员模块。此迁移要求 Submitpp 模块 ABI 11、Python Runtime API 13 和 `submitpp-pool-v17-runtime-v11`，旧池需重新建立。
