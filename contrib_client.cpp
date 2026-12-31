#include "clickhouse/base/input.h"
#include "clickhouse/base/output.h"

#include <cstddef>
#include <memory>
#include <utility>

namespace clickhouse {

/* Batch socket reads and writes for string columns. The compressed block
 * writer passes its own chunk size, which must take precedence. */
template <typename Buffer, typename Stream> class PhpSocketBuffer final : public Buffer
{
  public:
    explicit PhpSocketBuffer(std::unique_ptr<Stream> stream, std::size_t size = 65'536)
        : Buffer(std::move(stream), size)
    {
    }
};

using PhpBufferedInput = PhpSocketBuffer<BufferedInput, InputStream>;
using PhpBufferedOutput = PhpSocketBuffer<BufferedOutput, OutputStream>;

} // namespace clickhouse

#define BufferedInput PhpBufferedInput
#define BufferedOutput PhpBufferedOutput
#include "clickhouse/client.cpp" // NOLINT(bugprone-suspicious-include)
#undef BufferedOutput
#undef BufferedInput
