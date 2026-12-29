/*
 * (C) 2023 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#ifndef __WARABI_BUFFER_WRAPPER_H
#define __WARABI_BUFFER_WRAPPER_H

#include <mercury.h>
#include <mercury_proc.h>

namespace warabi {

class BufferWrapper {

    BufferWrapper(char* data, size_t size)
    : m_data{data}
    , m_size{size}
    , m_owned{false} {}

    public:

    BufferWrapper()
    : BufferWrapper{nullptr, 0} {}

    BufferWrapper(const BufferWrapper&) = delete;

    BufferWrapper(BufferWrapper&& other)
    : m_data(other.m_data)
    , m_size(other.m_size)
    , m_owned(other.m_owned) {
        other.m_owned = false;
    }

    static auto Ref(char* data, size_t size) {
        return BufferWrapper{data, size};
    }

    static auto Ref(const char* data, size_t size) {
        return BufferWrapper{const_cast<char*>(data), size};
    }

    void allocate(size_t size) {
        if(m_owned) delete[] m_data;
        m_size = size;
        if(m_size) {
            m_owned = true;
            m_data = new char[m_size];
        }
    }

    char* data() {
        return m_data;
    }

    const char* data() const {
        return m_data;
    }

    size_t size() const {
        return m_size;
    }

    ~BufferWrapper() {
        if(m_owned) delete[] m_data;
    }

    template<typename Archive>
    void save(Archive& ar) const {
        ar & m_size;
        ar.write(m_data, m_size);
    }

    private:

    char*  m_data;
    size_t m_size;
    bool   m_owned;

};

/**
 * @brief BufferWrapper received from another process. The buffer declares its
 * own size, so loading it checks that the received payload actually contains
 * that much data, and leaves the buffer empty and invalid otherwise. Same wire
 * format as BufferWrapper. PayloadSize is the Mercury function returning the
 * size of the payload being decoded.
 */
template<hg_size_t (*PayloadSize)(hg_handle_t)>
class ReceivedBuffer : public BufferWrapper {

    public:

    bool valid() const {
        return m_valid;
    }

    template<typename Archive>
    void load(Archive& ar) {
        size_t size = 0;
        ar & size;
        // the proc's buffer may extend past the data received, hence the
        // size of the payload has to be obtained from the handle
        auto proc = ar.get_proc();
        size_t received = PayloadSize(hg_proc_get_handle(proc));
        size_t consumed = hg_proc_get_size_used(proc);
        m_valid = consumed <= received && size <= received - consumed;
        if(!m_valid) return;
        allocate(size);
        if(size) ar.read(data(), size);
    }

    private:

    bool m_valid = false;

};

/**
 * @brief Buffer received as an argument of an RPC.
 */
using RequestBuffer = ReceivedBuffer<HG_Get_input_payload_size>;

/**
 * @brief Buffer received in the response to an RPC.
 */
using ResponseBuffer = ReceivedBuffer<HG_Get_output_payload_size>;

}

#endif
