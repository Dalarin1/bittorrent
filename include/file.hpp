#ifndef INCLUDE_FILE_HPP_
#define INCLUDE_FILE_HPP_

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace storage {

namespace fs = std::filesystem;

inline fs::path path_from_utf8(std::string_view text) {
    return fs::path(std::u8string(text.begin(), text.end()));
}

// Check existing parents before creating any files. Missing parents are allowed
// here and are created only after the whole torrent layout has passed validation.
inline void check_directory_chain(const fs::path &directory) {
    auto parent = directory.root_path();
    for (const auto &component : directory.relative_path()) {
        parent /= component;
        std::error_code error;
        const auto status = fs::symlink_status(parent, error);
        if (error == std::errc::no_such_file_or_directory)
            continue;
        if (error)
            throw fs::filesystem_error("Cannot inspect output directory", parent, error);
        if (status.type() == fs::file_type::not_found)
            continue;
        if (!fs::is_directory(status))
            throw std::runtime_error("Output parent is not a plain directory: " + parent.string());
#ifdef _WIN32
        const auto attributes = GetFileAttributesW(parent.c_str());
        if (attributes == INVALID_FILE_ATTRIBUTES || (attributes & FILE_ATTRIBUTE_REPARSE_POINT))
            throw std::runtime_error("Output parent is not a plain directory: " + parent.string());
#endif
    }
}

#ifdef _WIN32

class FileHandle {
  public:
    explicit FileHandle(HANDLE value = INVALID_HANDLE_VALUE) : value(value) {}
    ~FileHandle() {
        if (value != INVALID_HANDLE_VALUE)
            CloseHandle(value);
    }
    FileHandle(const FileHandle &) = delete;
    FileHandle &operator=(const FileHandle &) = delete;
    FileHandle(FileHandle &&other) noexcept : value(std::exchange(other.value, INVALID_HANDLE_VALUE)) {}
    FileHandle &operator=(FileHandle &&other) noexcept {
        std::swap(value, other.value);
        return *this;
    }
    HANDLE get() const { return value; }

  private:
    HANDLE value;
};

// Hold each ancestor without delete sharing until the file handle is acquired.
inline std::vector<FileHandle> open_directories(const fs::path &directory) {
    std::vector<FileHandle> handles;
    auto parent = directory.root_path();
    for (const auto &component : directory.relative_path()) {
        parent /= component;
        const auto open_parent = [&] {
            return FileHandle(CreateFileW(parent.c_str(), FILE_READ_ATTRIBUTES,
                                          FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
                                          FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr));
        };
        auto handle = open_parent();
        if (handle.get() == INVALID_HANDLE_VALUE) {
            const auto open_error = GetLastError();
            if (open_error == ERROR_FILE_NOT_FOUND || open_error == ERROR_PATH_NOT_FOUND) {
                if (!CreateDirectoryW(parent.c_str(), nullptr)) {
                    const auto error = GetLastError();
                    if (error != ERROR_ALREADY_EXISTS)
                        throw fs::filesystem_error("Cannot create output directory", parent,
                            std::error_code(static_cast<int>(error), std::system_category()));
                }
                handle = open_parent();
            }
        }
        BY_HANDLE_FILE_INFORMATION info{};
        if (handle.get() == INVALID_HANDLE_VALUE ||
            !GetFileInformationByHandle(handle.get(), &info) ||
            !(info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) ||
            (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT))
            throw std::runtime_error("Output parent is not a plain directory: " + parent.string());
        handles.push_back(std::move(handle));
    }
    return handles;
}

#else

class FileDescriptor {
  public:
    explicit FileDescriptor(int number = -1) : number(number) {}
    ~FileDescriptor() {
        if (number >= 0)
            ::close(number);
    }
    FileDescriptor(const FileDescriptor &) = delete;
    FileDescriptor &operator=(const FileDescriptor &) = delete;
    FileDescriptor(FileDescriptor &&other) noexcept : number(std::exchange(other.number, -1)) {}
    FileDescriptor &operator=(FileDescriptor &&other) noexcept {
        std::swap(number, other.number);
        return *this;
    }
    int get() const { return number; }

  private:
    int number;
};

inline FileDescriptor open_directory(const fs::path &directory) {
    constexpr int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
    FileDescriptor current(::open(directory.root_path().c_str(), flags));
    if (current.get() < 0)
        throw fs::filesystem_error("Cannot open output root", directory,
                                   std::error_code(errno, std::generic_category()));
    auto parent = directory.root_path();
    for (const auto &component : directory.relative_path()) {
        parent /= component;
        FileDescriptor next(::openat(current.get(), component.c_str(), flags));
        if (next.get() < 0 && errno == ENOENT) {
            if (::mkdirat(current.get(), component.c_str(), 0777) < 0 && errno != EEXIST)
                throw fs::filesystem_error("Cannot create output directory", parent,
                                           std::error_code(errno, std::generic_category()));
            next = FileDescriptor(::openat(current.get(), component.c_str(), flags));
        }
        if (next.get() < 0)
            throw fs::filesystem_error("Cannot open output directory", parent,
                                       std::error_code(errno, std::generic_category()));
        current = std::move(next);
    }
    return current;
}

#endif

} // namespace storage

class SFile {
  public:
    SFile() = default;
    SFile(const SFile &) = delete;
    SFile &operator=(const SFile &) = delete;

#ifdef _WIN32
    SFile(SFile &&) noexcept = default;
    SFile &operator=(SFile &&) noexcept = default;

    static SFile open(const std::filesystem::path &path, uint64_t size, bool existing) {
        auto parents = storage::open_directories(path.parent_path());
        SFile file;
        file.handle = storage::FileHandle(CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ,
                                  nullptr, existing ? OPEN_EXISTING : CREATE_NEW,
                                  FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr));
        if (file.handle.get() == INVALID_HANDLE_VALUE)
            throw std::filesystem::filesystem_error("Cannot open output file", path,
                std::error_code(static_cast<int>(GetLastError()), std::system_category()));

        BY_HANDLE_FILE_INFORMATION info{};
        if (!GetFileInformationByHandle(file.handle.get(), &info) ||
            GetFileType(file.handle.get()) != FILE_TYPE_DISK || info.nNumberOfLinks != 1 ||
            (info.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)))
            throw std::runtime_error("Output target is not a plain file: " + path.string());

        if (existing) {
            const uint64_t actual = (uint64_t{info.nFileSizeHigh} << 32) | info.nFileSizeLow;
            if (actual != size)
                throw std::runtime_error("Existing output file has the wrong size: " + path.string());
        } else if (!file.resize(size)) {
            throw std::filesystem::filesystem_error("Cannot size new output file", path,
                std::error_code(static_cast<int>(GetLastError()), std::system_category()));
        }
        return file;
    }

    bool resize(uint64_t size) const {
        LARGE_INTEGER end{};
        end.QuadPart = static_cast<LONGLONG>(size);
        return SetFilePointerEx(handle.get(), end, nullptr, FILE_BEGIN) && SetEndOfFile(handle.get());
    }
    bool sync() const { return FlushFileBuffers(handle.get()) != 0; }

    bool read(char *buffer, size_t size, uint64_t offset) const {
        return transfer(buffer, size, offset, [this](char *data, DWORD count, DWORD &done, OVERLAPPED &at) {
            return ReadFile(handle.get(), data, count, &done, &at);
        });
    }
    bool write(const char *buffer, size_t size, uint64_t offset) const {
        return transfer(buffer, size, offset, [this](const char *data, DWORD count, DWORD &done, OVERLAPPED &at) {
            return WriteFile(handle.get(), data, count, &done, &at);
        });
    }

  private:
    storage::FileHandle handle;

    template <class Buffer, class Operation>
    static bool transfer(Buffer buffer, size_t size, uint64_t offset, Operation operation) {
        while (size != 0) {
            OVERLAPPED at{};
            at.Offset = static_cast<DWORD>(offset);
            at.OffsetHigh = static_cast<DWORD>(offset >> 32);
            const auto count = static_cast<DWORD>(std::min<size_t>(size, MAXDWORD));
            DWORD done = 0;
            if (!operation(buffer, count, done, at) || done == 0)
                return false;
            buffer += done;
            size -= done;
            offset += done;
        }
        return true;
    }
#else
    SFile(SFile &&) noexcept = default;
    SFile &operator=(SFile &&) noexcept = default;

    static SFile open(const std::filesystem::path &path, uint64_t size, bool existing) {
        auto parent = storage::open_directory(path.parent_path());
        const int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
        SFile file;
        file.fd = storage::FileDescriptor(::openat(parent.get(), path.filename().c_str(),
                             flags | (existing ? 0 : O_CREAT | O_EXCL), 0666));
        if (file.fd.get() < 0)
            throw std::filesystem::filesystem_error("Cannot open output file", path,
                std::error_code(errno, std::generic_category()));

        struct stat info{};
        if (::fstat(file.fd.get(), &info) < 0)
            throw std::filesystem::filesystem_error("Cannot inspect output file", path,
                std::error_code(errno, std::generic_category()));
        if (!S_ISREG(info.st_mode) || info.st_nlink != 1)
            throw std::runtime_error("Output target is not a plain file: " + path.string());
        if (::flock(file.fd.get(), LOCK_EX | LOCK_NB) < 0)
            throw std::filesystem::filesystem_error("Cannot lock output file", path,
                std::error_code(errno, std::generic_category()));

        if (existing) {
            if (static_cast<uint64_t>(info.st_size) != size)
                throw std::runtime_error("Existing output file has the wrong size: " + path.string());
        } else if (!file.resize(size)) {
            throw std::filesystem::filesystem_error("Cannot size new output file", path,
                std::error_code(errno, std::generic_category()));
        }
        return file;
    }

    bool resize(uint64_t size) const {
        if (size > static_cast<uint64_t>((std::numeric_limits<off_t>::max)())) {
            errno = EFBIG;
            return false;
        }
        return ::ftruncate(fd.get(), static_cast<off_t>(size)) == 0;
    }
    bool sync() const { return ::fsync(fd.get()) == 0; }

    bool read(char *buffer, size_t size, uint64_t offset) const {
        return transfer(buffer, size, offset, [this](char *data, size_t count, off_t at) {
            return ::pread(fd.get(), data, count, at);
        });
    }
    bool write(const char *buffer, size_t size, uint64_t offset) const {
        return transfer(buffer, size, offset, [this](const char *data, size_t count, off_t at) {
            return ::pwrite(fd.get(), data, count, at);
        });
    }

  private:
    storage::FileDescriptor fd;

    template <class Buffer, class Operation>
    static bool transfer(Buffer buffer, size_t size, uint64_t offset, Operation operation) {
        constexpr auto max_count = static_cast<size_t>((std::numeric_limits<ssize_t>::max)());
        constexpr auto max_offset = static_cast<uint64_t>((std::numeric_limits<off_t>::max)());
        if (offset > max_offset || size > max_offset - offset)
            return false;
        while (size != 0) {
            const auto done = operation(buffer, std::min(size, max_count), static_cast<off_t>(offset));
            if (done < 0 && errno == EINTR)
                continue;
            if (done <= 0)
                return false;
            buffer += done;
            size -= done;
            offset += done;
        }
        return true;
    }
#endif
};

#endif // INCLUDE_FILE_HPP_
