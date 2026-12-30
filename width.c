// Benchmark only. Return zero to ask the package to handle an irregular
// block. Input is a length-delimited buffer, not a NUL-terminated string.
#include <limits.h>
#include <stddef.h>
#include <string.h>

size_t count_rows(const char *data, size_t length, size_t width, int quoted) {
    const char *end = data + length;
    size_t rows = 0;

    // A tab inside a quoted value can mask a missing field. The package
    // has already checked quote syntax. Inspect the spans between matching
    // quotes, including each part of a value containing doubled quotes.
    if (quoted) {
        const char *p = data;
        while ((p = memchr(p, '"', end - p)) != NULL) {
            if (p == data || p[-1] == '\t' || p[-1] == '\n') {
                do {
                    ++p;
                    const char *q = memchr(p, '"', end - p);
                    if (!q || memchr(p, '\t', q - p) || memchr(p, '\n', q - p))
                        return 0;
                    p = q + 1;
                } while (p < end && *p == '"');
            } else {
                ++p;
            }
        }
    }

    while (data < end) {
        const char *nl = memchr(data, '\n', end - data);
        // Bound the counter even for a record larger than one block.
        if (!nl || (size_t)(nl - data) > UINT_MAX)
            return 0;
        unsigned tabs = 0;
        for (const char *p = data; p < nl; ++p)
            tabs += *p == '\t';
        if (tabs != width - 1)
            return 0;
        data = nl + 1;
        ++rows;
    }
    return rows;
}
